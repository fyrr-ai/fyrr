# Write documents over HTTP

> **In short**
>
> - Send documents to `POST /v1/namespaces/{namespace}/documents` on the **writer**. The
>   first request for a name creates that namespace.
> - One request can add, change and delete documents. It is published whole or not at all,
>   and the answer comes once readers can see it.
> - Each document names its `readers`. In the default setup nobody reads a document that
>   names none.
> - After a timeout or a `503`, look up [whether you may send it again](#retrying-a-write).
> - [HTTP JSON API](http-api.md) covers the other routes, and how to freeze or delete a
>   namespace.

## Find what you need

| You want to | Read |
| --- | --- |
| Start a writer that takes documents | [Set up the writer](#set-up-the-writer) |
| Add or replace documents | [What a write request holds](#what-a-write-request-holds), [Rows](#rows) |
| Change only a part of a document | [Patches](#patches) |
| Change or delete many documents at once | [Changes by filter](#changes-by-filter) |
| Understand the answer | [The answer to a write](#the-answer-to-a-write) |
| Know how long a write can wait | [Order and waiting](#order-and-waiting) |
| Send many documents, or large ones | [Request limits](#request-limits) |
| Add an attribute or switch an index | [Changing the schema](#changing-the-schema) |
| Write only if the stored document is older | [Conditions](#conditions) |
| Keep a late write from undoing a delete | [Versioned deletes](#versioned-deletes-needs-v030) |
| Know whether you may send a write again | [Retrying a write](#retrying-a-write) |
| Look up an error | [Writer errors](#writer-errors) |

To try a first write on your own machine, follow
[A first write and a first search](http-api.md#a-first-write-and-a-first-search).

## An example

This request writes one document with the attribute `price`, and deletes another. The
first request for `main` also creates the namespace, with the attributes that `settings`
declares:

```sh
curl https://writer.example.com/v1/namespaces/main/documents \
  -H "Authorization: Bearer $FYRR_KEY" \
  -H "Content-Type: application/json" \
  -d '{"settings":{"attributes":{"price":"float"}},
       "upserts":[{"id":"a1","text":"Blue shirt","price":12.5,"readers":["usr:ann"]}],
       "deletes":["a0"]}'
```

```json
{"upserted":1,"deleted":1}
```

Now only callers who act as `usr:ann` find `a1`.

## Set up the writer

The writer and the reader can use the same file. This one has everything that both need:

```toml
[namespace]
name = "company"

[namespace.write_api]                              # this namespace takes documents over HTTP

[storage]
uri = "file:///var/lib/fyrr"                       # or s3://bucket/prefix

[embedding]                                        # leave out if you send every vector yourself
endpoint = "https://embeddings.example.com/v1"
model = "BAAI/bge-m3"
dimensions = 1024
api_key = { env = "FYRR_EMBEDDING_API_KEY" }
reader_live = true

[embedding.spend]                                  # millionths of a US dollar
limit_microusd = 50000000
max_call_microusd = 2000

[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
encryption_key = { env = "FYRR_ENCRYPTION_KEY" }   # 64 hexadecimal characters

[[identity.api_keys]]                              # for the program that writes
name = "loader"
key = { env = "FYRR_API_KEY_LOADER" }
roles = ["write"]

[[identity.api_keys]]                              # for the program that searches
name = "app"
key = { env = "FYRR_API_KEY_APP" }
roles = ["read"]
readers = ["usr:ann", "grp:engineering"]

[writer.serve.admin]                               # the address that takes documents
listen = "127.0.0.1:8081"
operator_token = { env = "FYRR_OPERATOR_TOKEN" }

[reader.http]                                      # the address that answers searches
listen = "127.0.0.1:8080"
public_url = "https://fyrr.example.com/mcp"
```

1. Set the variables that the file names. [Two keys](identity.md#the-two-keys) and
   [API keys](identity.md#identityapi_keys) show how to make the secrets.
2. Publish the API keys, then start the writer:

   ```sh
   fyrr writer keys
   fyrr writer serve
   ```

3. Write a first document to `namespace.name`, here `company`. **The reader needs it before
   it answers anything,** also when your program uses other namespaces. If `company` does
   not exist, the reader exits with `namespace_unavailable` (before v0.3.0
   `storage_unavailable`). If `company` exists but nothing was written to it, the reader
   answers `503 publication_unavailable`.
4. Start the reader with `fyrr reader serve`.

**The first request for a name creates that namespace.** You can write any namespace that
the key's prefix allows, not only `namespace.name`. A request with only `settings` creates
an empty namespace.

**Settings of a new namespace.** The defaults come from `[namespace]` in the writer's file.
The `settings` of the first request override them key by key, and what they do not name
stays as in the file. They have the same names, as JSON:

```json
{"settings": {"analyzer": {"language": "german"}, "fts_positions": true,
              "attributes": {"sku": "string", "price": "float"}}}
```

**Declare the attributes in the first request.** Later requests can add attributes on their
own ([inferred](tuning.md#inferred-attributes)). In a namespace that holds no document yet,
an attribute that `settings` does not declare is `400 attribute_undeclared`.

**Decide who reads before the first write.** In a namespace that is not
[open](tuning.md#namespacewrite_api) (the default), nobody reads a row that names no
`readers`. In an open one every signed-in caller reads every API row, and an API row
may not name `readers`. A namespace cannot change from one to the other.

**Search connector and API documents together** (needs v0.3.0). Add
[`[[sources]]`](tuning.md#namespacewrite_api) when creating the namespace. HTTP
writes only affect source `_api`, even when a connector uses the same document ID.
Fetch by `source_id` and `root_id` to select one document. Each connector keeps
its own access rules.

## What a write request holds

The body is one JSON object, sent as `application/json` without a `Content-Encoding`. Broken
JSON, too deep nesting, a number out of range or a member named twice, at any depth, is
`400 body_invalid`.

| Key | What it does |
| --- | --- |
| `upserts` | [Rows](#rows) that create documents or replace them. |
| `patches` | Rows that [change parts](#patches) of documents that exist. |
| `deletes` | IDs to delete. An ID that does not exist is no error. |
| `delete_where` | Deletes every document that matches a [filter](#changes-by-filter). Needs `admin`. |
| `patch_where` | Patches every document that matches a [filter](#changes-by-filter). Needs `admin`. |
| `conditions` | Applies a change only if the stored document meets a [condition](#conditions). Needs `admin`. |
| `settings` | The [settings](tuning.md#namespace) of a new namespace, or a [schema change](#changing-the-schema) of an existing one. |
| `idempotency_key` | Makes the request [safe to repeat](#retrying-a-write). Required for [large sectioned upserts](#sections-needs-v030). |

An `id` may occur once in a request, over `upserts`, `patches` and `deletes` together.
Otherwise the answer is `400 duplicate_id`.

For an existing namespace, `settings` may add `attributes` and set `attribute_indexes`.
Settings that repeat what the namespace has change nothing. Any other difference is
`409 namespace_settings_fixed`.

## Rows

**An upsert replaces the whole document, its readers and attributes included.** Send
everything again each time, or change only a part with a [patch](#patches).

| Member | Value |
| --- | --- |
| `id` | Required. A string of 1 to 512 bytes, without surrounding whitespace or control characters. |
| the text | Required unless you send [sections](#sections-needs-v030). Use the key `text_attribute` (default `text`). At most 16 KiB, without a NUL character. |
| `readers` | A list of `usr:<id>` and `grp:<id>`, each at most 600 bytes. An open namespace refuses it, even when empty: `400 readers_not_enforced`. |
| `vector` | The vector of the text, as a list of numbers. Omit it or send `null` for keyword search only (needs v0.3.0) or to let a configured provider embed the text. |
| [document metadata](#document-metadata-needs-v030) | Optional source URI, source type, author, project and update time. |
| an [attribute](tuning.md#namespaceattributes) | Its value. fyrr adds an undeclared attribute with a [type inferred](tuning.md#inferred-attributes) from the value. |
| a [vector attribute](tuning.md#namespacevectors) | A list of numbers or `null`. A `multi` one takes a list of such lists. |

**Vectors.** A `vector` must have the dimension of the namespace. Very large numbers, and
vectors that are zero or round to zero, are refused too
([which vectors are accepted](tuning.md#which-vectors-are-accepted)). The answer is
`400 vector_invalid`.

**Keyword search only** (needs v0.3.0). Omit `[embedding]`, vector attributes and
`settings.embedding`, and send text without vectors on the first write. The
namespace then refuses vectors. Use an upsert to replace text.

In a namespace with vectors, the [`[embedding]`](configuration.md#embedding) provider
embeds rows that bring no vector. Without a provider such a row is
`400 embedding_not_configured`.

**Bring all vectors yourself** and fyrr makes no embedding call. This includes the
vectors of vector attributes with `from`. To omit `[embedding]` in v0.3.0, send
`settings.embedding` or supply a `vector` on every upsert in the very first request.
If you start with settings alone without `settings.embedding`, a delete alone or
`writer namespace create`, add an explicit [`[embedding]`](configuration.md#without-an-embeddings-service)
table before creating the namespace.

To declare the model in the first request, use `settings.embedding`.

- `model` and `dimensions` default to those of the writer's `[embedding]`, and without that
  table to `BAAI/bge-m3` and 1024. So set the dimension of your vectors. It must be a
  multiple of 8, at most 8192, or the answer is `400 settings_invalid`.
- `fingerprint` is derived from them, so leave it out. One that does not match is
  `400 settings_invalid` for a new namespace and `409 namespace_settings_fixed` for an
  existing one.

### Sections (needs v0.3.0)

To search a long document by passage and fetch it in order, send a nonempty
`sections` array instead of the row's text and vector. In this private namespace,
staff can read the first page and operations can read both.

```json
{"upserts":[{"id":"guide","readers":["grp:staff","grp:ops"],"sections":[
  {"text":"Restore the backup.","location":{"kind":"page","index":1}},
  {"text":"Check the logs.","location":{"kind":"page","index":2},"readers":["grp:ops"]}
]}]}
```

- Each section makes one record. Give it a nonempty `text` within the
  [same limit as a single text](#rows), even if the namespace uses another
  key for the row's text.
  `"sections":null` selects the single-text form.
- To check the [row limit](#request-limits), count the bytes of the row's
  JSON in UTF-8 as if every section's `text` were `""`. Locations, readers and
  vectors still count. The original request must fit the body limit.
- If any upsert exceeds 1 MiB **including** section text, get an
  [idempotency key](#use-an-idempotency-key) from a v0.3.0 writer **before**
  sending the request. Use the same API key for both steps. It must have
  `write` and `admin` for the namespace and **no** `sources` restriction at
  both steps. A `namespace_prefix` can still limit the namespaces it serves.
  To start a namespace, first publish a small document
  with its readers and declare the attributes you need. Settings alone do
  not enable keys.
- Use only declared attributes throughout that batch. Omit `settings`,
  `delete_where` and `patch_where`. The writer returns `413 row_too_large` for
  a missing key, a key from a pre-v0.3.0 writer, insufficient scope for a
  large upsert or a filter write in that batch. Keyed settings and schema changes give
  `409 idempotency_schema_change`.
- After JSON decoding, all section texts together must fit
  [`writer.document_max_bytes`](reader-writer.md#document-size) (8 MiB by
  default). The writer replaces all sections together under one document ID.
- A `location` has a `kind`, an optional `label` and an optional unsigned 32-bit
  `index`. The [ID and metadata limits](limits.md) apply to the kind and
  label. Use distinct, stable locations. They determine record IDs. At most
  one section can omit its location.
- Omit `readers` to inherit the document's readers. An explicit list keeps only
  references also named on the document. An empty list hides that section from
  everyone. Open namespaces refuse section readers.
- Supply a `vector` for every section and every other upsert in the request,
  or omit them all. The same vector rules apply as for a single text.
- A patch by ID or filter updates attributes and document readers on every
  record. Section restrictions still apply. To change the text or vectors of
  a multi-record document, replace it with an upsert. A text patch with a
  vector on such a document returns `409 rejected`.

New namespaces reserve `sections`. In an existing namespace that already uses
that name for an attribute or its text key, it keeps its original meaning.

### Document metadata (needs v0.3.0)

Give a document a link to its original page and filter it alongside connector documents.
Send these fields directly on an upsert. They need no attribute declarations.
This example uses a private namespace (`open = false`).

```json
{"upserts":[{"id":"backup","text":"Run the restore job.","readers":["grp:engineering"],
 "source_uri":"https://example.test/guide/backup","source_type":"guide",
 "author":"Ada","project":"Ops","updated_at":"2026-09-23T14:00:00+02:00"}]}
```

| Field | Value | Omitted or `null` |
| --- | --- | --- |
| `source_uri` | URI to show and fetch, up to 4096 bytes | The document's `id` |
| `source_type` | Kind of document, up to 512 bytes | `api` |
| `author`, `project` | Up to 1024 bytes each | No value |
| `updated_at` | RFC 3339 timestamp with an offset or `Z`, stored in UTC | No value |

Use nonempty strings without surrounding whitespace or control characters.
A string outside these bounds returns `400 document_invalid`. A wrong type or invalid
timestamp returns `400 body_invalid`. The time follows the [datetime rules](tuning.md#namespaceattributes).

Use `source_uri` for fetch. Filters and conditions cannot compare it.
A condition can compare `updated_at` with a literal timestamp.
`{"row":"…"}` can only refer to a declared attribute.

Each upsert resets omitted fields to their defaults. Both `patches` and `patch_where`
preserve these fields and refuse attempts to set them. To change one, send a full upsert
with the same `id` and include the readers again for a private namespace.

## Patches

A row of `patches` holds an `id` and only what changes. Everything it does not name stays
as stored, the vector included, and nothing is embedded. This body sets one attribute of
the document `a1` and clears another:

```json
{"patches":[{"id":"a1","price":9.9,"color":null}]}
```

- **Attributes.** A value replaces the stored one, and `null` clears a declared attribute.
  An undeclared attribute is [inferred](tuning.md#inferred-attributes), as for an upsert.
- **Readers.** `readers` replaces the whole list.
- **Text.** For keyword search only (needs v0.3.0), replace text with an upsert.
  A text patch returns `400 text_not_patchable`. In a vector namespace, send the new
  text together with its `vector` for a single record. Replace a [multi-record
  document](#sections-needs-v030) with an upsert. Text alone returns `400 text_not_patchable` with
  a provider and `400 embedding_not_configured` without one. A `vector` alone returns
  `400 vector_not_patchable`. A `null` vector counts as left out.
- **Vector attributes** cannot be patched (`400 vector_not_patchable`). Neither can the
  attribute that one is embedded from (`400 text_not_patchable`). Use an upsert.
- **A document that does not exist** is skipped. A patch never creates one.

## Changes by filter

`delete_where` takes a [filter](mcp-tools.md#filters). `patch_where` takes a filter and the
values to `set`:

```json
{"delete_where": {"field": "price", "op": "lt", "value": 5},
 "patch_where": {"filter": {"field": "price", "op": "gte", "value": 100},
                 "set": {"stock": 0}}}
```

- **Order.** Deletes by filter come first, then patches by filter, then the changes by ID.
  So one request can replace all documents of a group.
- **Role.** Both need `admin` besides `write`, because the counts tell about documents that
  the key may not read. Without it the answer is `403 forbidden`. `null` counts as left
  out.
- **Readers do not limit the filter.** It matches every document that the API wrote to
  this namespace, whoever may read it.
- **`set`** is a patch of at most 1 MiB, without an `id`. It takes declared attributes and
  `readers`. A text is refused, and an undeclared attribute is `400 attribute_undeclared`.
- **At most 10,000 documents for each filter.** One more refuses the whole request with
  `409 rejected`, and no document changes. The limit counts matches of `patch_where` that
  `delete_where` also deletes.
- **When it runs.** The writer evaluates each filter once, after every request published
  before this one.
- **A bad filter** is `400 filter_invalid`: a field or value that the schema does not
  allow, or a `datetime` whose year in UTC is outside 0000–9999. An unknown `op` or a
  missing member is `400 body_invalid`.
- **Datetimes** compare [as in searches](mcp-tools.md#filters). A bound between two
  microseconds can select other documents than a rounded one.

When both kinds of change meet on one document, the change by ID wins. An upsert applies
even if the filter deleted the document. A patch by ID overrides the fields it names in
`set`, but is skipped if the filter deleted the document. A failed condition skips only the
change by ID. The filters still apply.

## The answer to a write

`200` means that readers can be served the whole request, or that every change in it was
skipped. A `cached` search can still show the version before it for a moment. A
[`strong`](http-search.md#consistency) one does not. A request answered `200` is never
refused later.

| Field | Present | Counts |
| --- | --- | --- |
| `upserted`, `deleted` | always | Upserts and deletes by ID that applied. A delete of a missing ID counts. |
| `patched` | with `patches` | Patches of documents that exist. |
| `skipped` | with `patches` or `conditions` | Patches of missing documents, and changes whose condition was not met. |
| `delete_where_matched` | with `delete_where` | Documents that the filter matched, also zero. |
| `patch_where_matched` | with `patch_where` | Documents that the filter matched, without those that `delete_where` deleted. |

- **Filter counts** describe the matches before the changes by ID. A document that the
  filter deletes and an upsert writes again counts in both. The answer names no matched
  IDs.
- **Counts by ID are best effort.** Requests that arrive together can be published
  together. A patch or conditional change that a later one of them replaces or deletes
  counts as skipped.

## Order and waiting

- **A complete write can pass an upload in progress (needs v0.3.0).** It uses the schema
  available at the time. If you need a new attribute, wait for the write that adds it to
  succeed. If both requests touch the same document, the writer refuses the late upload
  with `503 busy` when it finishes. Check for intervening changes before resending.
- **Complete writes through one writer** keep their order for the same documents.
  Filters, settings, namespace creation and schema changes touch every document
  in that namespace.
  A delete or a change to the readers of a document waits for an earlier complete
  upsert of that document, including any embeddings.
- **Waiting requests share a publication**, up to 1,000,000 rows and
  `writer.commit.group_max_bytes`.
- **At most 8 complete requests at once.** This includes `/write-key` requests. The ninth
  gets `503 busy`. A write whose client went away counts until it is finished.
- **Another process has the namespace.** Maintenance, a restore or another writer can hold
  its [lease](architecture.md#publication). A write waits up to 10 minutes for it, and then
  gets `503 busy` with nothing written.
- **Set the client timeout well above 10 minutes.** Those 10 minutes start only after the
  upload, the embeddings and the earlier writes to the same documents.
- **Two writers for one namespace** take turns at publication. They can prepare
  writes concurrently, so a request that finishes uploading first can publish last.
  [Large sectioned upserts](#sections-needs-v030) check for intervening changes.
  A busy one publishes for about 10 seconds and then pauses for half a second.
  So expect to wait about 10 seconds for each process ahead of you, plus any
  publication or maintenance in progress.
- **Slow embeddings.** Send a delete or a change to readers by ID in a separate
  request. It can pass an upsert waiting for embeddings once the writer knows
  the requests touch different documents. It may still wait for a shared
  publication or for an intervening request that touches both documents or
  the whole namespace. A request that creates a namespace or adds attributes
  is prepared alone, after the ones before it.
- **Revoking a key** does not cancel a request that was already accepted.
- **Idle namespaces cost nothing.** Without waiting writes, the committer regularly checks
  only the configured namespace.

## Request limits

| What | Limit | Beyond it |
| --- | --- | --- |
| Body | 256 MiB, or `writer.commit.group_max_bytes` if that is less | `413 body_too_large` |
| Upserts, patches and deletes together | 50,000 | `413 too_many_rows` |
| One row excluding [section text](#sections-needs-v030) | 1 MiB | `413 row_too_large` |
| Text of a row or section | 16 KiB | `413 text_too_large` |
| `settings` | 64 KiB | `413 settings_too_large` |
| Records of the request | `writer.commit.group_max_bytes` | `413 request_too_large` |
| Stored readers and metadata of the rows, with 512 bytes for each row | 1.5 GiB | `413 request_too_large` |
| Stored records that the patches load | `writer.commit.group_max_bytes` | `409 rejected` |
| Pause while the body arrives | 30 seconds | `408 request_timeout`, nothing written |
| Whole body | 5 minutes | `408 request_timeout`, nothing written |

**Uploads (needs v0.3.0).** A writer takes 16 uploads at once across all namespaces.
They share one body limit. The writer counts bytes as they arrive, rounded up to 1 KiB,
even with `Content-Length`. One upload can use the whole limit. A complete body still
counts until it fits in the separate space for preparation, also one body limit.

If there are too many uploads or the bytes do not fit, the writer answers `503 busy`
with `Retry-After: 1`. It also answers `busy` if [writes that go ahead](#order-and-waiting)
in the same namespace touch more than 50,000 IDs in total while you upload. Nothing was
written. Wait a second and check for intervening changes before retrying.

**Many documents.** `upsert_batches` in the Python client and `upsertBatches` in the
TypeScript client split a finite list into requests, in order. The defaults are 1,000 rows
and 8 MiB for each body, and a repeated ID starts a new request. Send each one with `write`
and check its answer before the next. For a sectioned row over the batching helper's
limit, use `write` directly. In both clients include the required key for
[large rows](#sections-needs-v030) and leave room for it in the body. Earlier
requests stay written when a later one fails, so keep changes that belong
together in one `write`.

## Changing the schema

Send `settings` alone to add attributes or to switch indexes of an existing namespace:

```json
{"settings": {"attributes": {"stock": "int", "note": "string"},
              "attribute_indexes": {"price": {"index": false}, "note": {"ngram": true}}}}
```

The answer is `{"upserted":0,"deleted":0}` once the new schema is published. Changes in the
same request with rows, deletes, filters or conditions are refused with
`400 schema_change_with_rows`. You do not need a schema change for an attribute whose type
fyrr can [infer](tuning.md#inferred-attributes).

fyrr lays the settings over those that the namespace has at that moment. So two changes at
once both apply, and what you repeat or leave out stays as it is.

| You want to | Send | What happens |
| --- | --- | --- |
| Add an attribute | Its name and type under `attributes` | Older documents read `null`. Find them with `{"field": "stock", "op": "eq", "value": null}`. |
| Switch an index off | `"index": false` | The index is dropped at once. Filters then scan the attribute. |
| Switch it on again | `"index": true` | The next maintenance builds it. This also clears a choice between `bitmap` and `btree`. |
| Choose the index of a `string` | `"index": "bitmap"` for few repeated values, `"btree"` for many distinct ones | The old index serves until maintenance publishes the new one. `true` lets fyrr choose, currently a B-tree. |
| Search in the text of an attribute | `full_text` for a `string` or an array of strings, `ngram` for a `string` | The next maintenance builds the text index. |
| Change an [analyzer](tuning.md#analyzer-of-a-full-text-index) | `analyzer` | The old index serves until maintenance publishes the new one. |
| Drop a full-text index | `"full_text": false` | The index is dropped. Its analyzer is kept for later. |

- **Until an index is built,** filters and sorts on the attribute scan the table, within the
  request deadline ([filters](mcp-tools.md#filters)). `fyrr writer serve` starts the
  maintenance on its own. `fyrr writer maintain` runs it by hand.
- **See the progress** in the [namespace report](http-api.md#namespace-report), for example
  `"status":{"requested":"bitmap","actual":"btree","pending":true}`.
- **Types are final.** Another type is `409 attribute_type_change_refused`, also for the
  elements of an array.
- **Attributes stay.** `null` for an attribute is `409 attribute_removal_refused`.
- **Other mistakes.** An unknown name, or an option that the type cannot have, is
  `400 settings_invalid`. Any other setting is `409 namespace_settings_fixed`.
- **No documents yet.** A namespace created with `settings` alone keeps its schema until its
  first rows are published: `409 namespace_not_published`.
- **Waiting.** The change waits up to 10 minutes for maintenance of the same writer, which
  normally yields after its current step. Overdue maintenance goes first. For any other
  holder of the namespace the writer retries for about 5 s. Then it answers `503 busy`:
  send the request again.

## Conditions

Use a condition to change a document only if the stored one is as you expect. This upsert
writes only when the stored `modified` is older than its own. Declare `modified` as a
`datetime` before you use it, because fyrr would
[infer](tuning.md#inferred-attributes) a `string`:

```json
{"upserts": [{"id": "a1", "text": "Blue shirt", "price": 12.5,
              "modified": "2026-02-01T00:00:00Z", "readers": ["usr:ann"]}],
 "conditions": {"a1": {"field": "modified", "op": "lt", "value": {"row": "modified"}}}}
```

`conditions` maps an `id` of the request to a [filter](mcp-tools.md#filters). The `value` of
a comparison may be `{"row": "<attribute>"}`: the value that your own row holds for that
declared attribute, or `null` when it holds none. A delete has no row to refer to.

| The stored document | Upsert | Patch | Delete |
| --- | --- | --- | --- |
| Meets the condition | Applied | Applied | Applied |
| Does not meet it | Skipped | Skipped | Skipped |
| Does not exist, without a [versioned delete](#versioned-deletes-needs-v030) | Applied: creates it | Skipped | Skipped except for a versioned delete |

- **A skipped change is not an error.** The other changes of the request apply. Compare
  `skipped` in [the answer](#the-answer-to-a-write).
- **Role.** Conditions need `admin` besides `write`, because the result tells about a
  document that the key may not read. Without it the answer is `403 forbidden`.
- **When it is tested.** The writer tests the condition when it applies the change, after
  every request published before.
- **Missing values.** An attribute that the document lacks is `null`. Every comparison with
  it is false, except `eq` with `null`. To write in that case too, combine both tests with
  `or`: `{"or": [{"field": "modified", "op": "eq", "value": null}, …]}`.
- **A bad condition** is `400 condition_invalid`. Look for one of these:
  - a field, operator or value that the filter does not allow, or an undeclared attribute
  - an `id` that is not in the request
  - a row reference for a delete
  - a `datetime` whose year in UTC is outside 0000–9999
- **Empty.** `{}` counts as left out. Any value that is not an object, also `null`, is
  `400 body_invalid`.

### Versioned deletes (needs v0.3.0)

If your events can arrive out of order, keep the version of a delete for as long
as a late event can arrive. Set `delete_version_retention = "7d"` under `[writer]`
on every writer, including the one that runs maintenance. It is off by default.

Use one declared `int`, `uint` or `datetime` attribute as the version. Dates compare
at UTC microsecond precision. Send a single `lt` condition on that attribute.
For example, to delete `a1` at version 5 if its stored version is older, send

```json
{"deletes":["a1"], "conditions":{"a1":{"field":"version","op":"lt","value":5}}}
```

This works even if the delete arrives first. Repeating it returns the same
`deleted` count without extending the seven days. A higher delete advances the
version. To compare an upsert with the delete, send

```json
{"upserts":[{"id":"a1","text":"Blue shirt","version":3,"readers":["usr:ann"]}],
 "conditions":{"a1":{"field":"version","op":"lt","value":{"row":"version"}}}}
```

- Versions 3 and 5 count as `skipped`. Version 6 creates the document and clears
  the delete. A patch of a deleted document always counts as `skipped`, even at 6.
- While the delete is kept, other conditions cannot recreate the document.
  Unconditional changes still apply and clear the record. Use the same condition
  on every event in the stream.
- **After seven days even version 3 can create the document again.** The writer
  checks expiry on each write. Maintenance removes expired records. Set the
  duration to `"0d"` to stop recording new deletes while cleaning up old ones.

The writer stores the attribute, value and expiry in the delete marker in the
same publication. Search, fetch, listings and aggregates omit it. Restore and
namespace copy keep its original expiry.

## Retrying a write

First look at what you got:

| Answer | Was it written? | What to do |
| --- | --- | --- |
| `200` | Yes, except what `skipped` counts | With patches or conditions, check [`skipped`](#the-answer-to-a-write). |
| `409 idempotency_key_invalid` | **Unknown** for an earlier attempt with this key | [Compare with the stored documents](#use-an-idempotency-key) first. |
| `400`, `401`, `403`, `404`, `405`, `408`, any other `409`, `413`, `415`, `424` | No | Fix the cause that the [code](#writer-errors) names. Only then send it again. |
| `503 busy` | No | Wait for `Retry-After` and check for intervening changes. Keep the same key and bytes on retry. |
| `503 newer_release_required`, `503 embedding_spend_limit_exceeded`, `503 hashing_key_mismatch` | No | Do not retry. An operator has to act. |
| `503 outcome_unknown`, `503 unavailable`, a client timeout, a lost connection | **Unknown** | Repeat it with its idempotency key, or compare with the stored documents first. |

An unknown write was published whole, or not at all, or can still appear. **Without an
idempotency key, a repeat is a new write:**

- It never makes a second document, because the `id` is the same.
- It can overwrite later changes to the same documents, and run your filters again over
  documents added since. [Conditions](#conditions) guard changes by ID, but not filters.
- It can write to a namespace that was deleted and created again under the same name.

**Switch off the automatic retries of your HTTP library** for writes without an idempotency
key. Many libraries repeat a request on their own after a timeout or a `503`, also without
`Retry-After`. The Python and TypeScript clients of fyrr never repeat a write with an unknown
outcome.

### Use an idempotency key

Get a key from the writer before you send any rows. The namespace must have taken a write
already, and `settings` alone do not count. The keyed request may not hold `settings` or
undeclared attributes. Make those changes first, in a request of their own.

This example deletes by filter, so its API key needs `admin` besides `write`:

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

If the outcome is unknown, repeat **only the last command**, with the same file bytes and
the same API key. A fresh key would start a new write.

- **If the write was committed,** you get the original counts, and nothing runs again. This
  also holds after a restart, a later edit, a restore of the content or a freeze.
- **If it was not committed,** it is judged like a first attempt, including the
  document check below for large rows. A namespace frozen meanwhile refuses it.
- **Every attempt is authorized again.** The key still needs `write` for the namespace, and
  `admin` for filters and conditions. The [additional permissions for a large
  upsert](#sections-needs-v030) apply only when there is no saved answer.
- **Attempts at the same time** can each prepare rows and pay for embeddings. Only one is
  applied.
- **A published write uses the key up,** also with zero matches or only skipped changes, and
  **also when you got an error**, such as `503 outcome_unknown` or a timeout. So never put
  other changes under the same key: they are refused with `409 idempotency_key_conflict`.
- **A refused write does not use it up.** After `409 rejected` the same request can succeed
  later, for example once a filter matches fewer documents.

**Large sectioned upserts (needs v0.3.0).** When the [row size requires a
key](#sections-needs-v030) and there is no saved answer, the writer checks every
ID at publication, including small rows, patches and deletes. If any stored document or delete marker
changed since the writer issued the key, the **whole request** fails with
`409 idempotency_key_invalid`, even if a condition would skip that ID. Embeddings
may already have been paid for. A skipped patch of a missing document leaves no
marker. Changes to other IDs do not trigger this check.

Check the current content and readers before starting a new write. Never replace
a refused key automatically. A restore brings back older document versions, and
maintenance can remove expired [versioned deletes](#versioned-deletes-needs-v030).
The check cannot detect changes lost that way. Reconcile pending batches before
a restore or the end of delete retention.

**Send the request soon after you get the key.** A key works while at most 16 other keyed
writes to the namespace, by any caller, have succeeded since it was issued. The stored
result of a write is lost after 16 more. Writes without a key, maintenance and time do not
count. A key can so expire while the request waits in a busy queue.

**When a key has expired,** the answer is `409 idempotency_key_invalid`. It does not tell
you whether the original write succeeded. Compare with the stored documents before you
write again. The same holds when the namespace was deleted and created again.

**Upgrade every writer before the first keyed write.** Keyed writes need a serving head of at
least 4.3. [Older writers](upgrades.md#compatibility) refuse it.

## Writer errors

The routes of the writer's [administration
listener](reader-writer.md#the-administration-listener) answer an error as
`application/json` with `{"error":"<code>"}`. A `401` carries `WWW-Authenticate: Bearer`.
`503 busy` carries `Retry-After: 1`. **After `503 outcome_unknown` or `503 unavailable` the
write may have been applied**, so they carry none: follow [Retrying a
write](#retrying-a-write) before you send it again. Only `GET /admin/status`, which changes
nothing, answers `503 unavailable` with `Retry-After: 1`. Only the [SCIM
routes](identity.md#scim) (`/scim/v2/*`) differ: they answer SCIM error bodies (RFC 7644,
`application/scim+json`).

A refused request changes no document. When the refusal comes late, such as `503 busy`, two
things can stay: a namespace that the request created, with its settings, and an attribute
that it [inferred](tuning.md#inferred-attributes).

### The caller or the address is wrong

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `unauthorized` | `401` | The API key or operator token is missing or not known. | Check the header. Publish the key with `fyrr writer keys`. |
| `forbidden` | `403` | The key lacks the role, or its `namespace_prefix` excludes the namespace. | Use a key with the [role](http-api.md#routes). Filters and conditions need `admin` too. |
| `not_found` | `404` | The path, the namespace name or the namespace to freeze does not exist. | Check the name. See [below](#when-the-writer-answers-not_found). |
| `method_not_allowed` | `405` | The route does not take this method. | Use the method in [Routes](http-api.md#routes). `/admin/status` takes `GET`, and says so in `Allow`. |
| `unsupported_media_type` | `415` | The body is not `application/json`, or has a `Content-Encoding`. | Send plain JSON. |

### The request is invalid

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `body_invalid` | `400` | The body is not the JSON object that the route takes. | Look for an unknown or repeated member and a wrong type. For a `DELETE`, repeat the exact name. |
| `empty_request` | `400` | The request holds no change. | Send at least one change or `settings`. |
| `id_missing` | `400` | A row has no `id`, or one that is not a string. | Add it. |
| `duplicate_id` | `400` | An `id` occurs twice in the request. | Keep one change for each `id`. |
| `document_invalid` | `400` | An `id`, a reader token, a text or a metadata string breaks its [rule](#rows). | Check length, whitespace, control and NUL characters, and `usr:` or `grp:`. |
| `text_missing` | `400` | An upsert has no text, or a text is empty or not a string. | Send it under `text_attribute`. |
| `text_not_patchable` | `400` | A patch changes a text without its vector, or `patch_where` changes a text. | See [Patches](#patches). |
| `namespace_has_no_vectors` | `400` | A row supplies a vector in a keyword-only namespace (needs v0.3.0). | Omit the vector or [create a vector namespace](#rows). |
| `vector_invalid` | `400` | A vector has the wrong dimension or a bad number, or its length is zero. | Compare with the namespace's [settings](http-api.md#namespace-report). |
| `vector_not_patchable` | `400` | A patch holds a vector without the text, or a vector attribute. | See [Patches](#patches). |
| `embedding_not_configured` | `400` | A text in a vector namespace has no vector, and the writer has no `[embedding]` provider. | Send the vector, or configure a [provider](configuration.md#embedding). |
| `readers_invalid` | `400` | `readers` is not a list of strings. `null` is not one. | Send a list, or leave it out. |
| `readers_not_enforced` | `400` | The namespace is open, so `readers` would not protect the row. | Leave `readers` out, or create a namespace with `"write_api": {"open": false}`. |
| `attribute_undeclared` | `400` | The attribute is not declared, and fyrr cannot [infer](tuning.md#inferred-attributes) it here. | Declare it with a [schema change](#changing-the-schema). |
| `attribute_type_mismatch` | `400` | A value does not fit the type of its attribute. | Send a value of the [declared type](tuning.md#namespaceattributes). |
| `attribute_value_invalid` | `400` | The type is right, but the value is not allowed. | Check its [format and range](tuning.md#namespaceattributes). |
| `attribute_value_too_large` | `400` | A value is longer than its type allows. | Shorten it. A `string` holds 4096 bytes. |
| `attribute_name_invalid` | `400` | The name of an attribute is not allowed. | Rename it. |
| `attribute_name_reserved` | `400` | fyrr uses this name itself. | Rename it. |
| `attribute_limit_exceeded` | `400` | The namespace would have more than 128 attributes. | Use fewer. |
| `condition_invalid` | `400` | A condition does not fit the schema or the request. | See [Conditions](#conditions). |
| `filter_invalid` | `400` | A filter names a field or value that the schema does not allow. | See [Changes by filter](#changes-by-filter). |
| `settings_invalid` | `400` | The settings are wrong: for example a bad name, too large a schema, or `rerank` without `[namespace.rerank]` in the writer. | Correct them. |
| `schema_change_with_rows` | `400` | The request changes the schema and holds other changes. | Send the [schema change](#changing-the-schema) alone. |
| `invalid_argument` | `400` | Only `/admin/*`: the path exceeds 4096 bytes, or `If-Match` or `Idempotency-Key` exceeds 256 bytes. | Shorten it. |

### The request is too large or too slow

[Request limits](#request-limits) has the values.

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `body_too_large` | `413` | The body is over its limit. | Split the request. |
| `too_many_rows` | `413` | More than 50,000 upserts, patches and deletes. | Split the request. |
| `request_too_large` | `413` | The records, or their readers and metadata, are too large together. | Split the request. |
| `row_too_large` | `413` | One row exceeds 1 MiB excluding section text, or the request cannot use the [section text exception](#sections-needs-v030). | Shorten the row or follow the [large upsert requirements](#sections-needs-v030). |
| `text_too_large` | `413` | One text is over 16 KiB. | Split the text into [sections](#sections-needs-v030). |
| `document_too_large` | `413` | One document is over the writer's [`document_max_bytes`](reader-writer.md#writer) or `commit.group_max_bytes`. | Shorten it, or raise the setting. |
| `settings_too_large` | `413` | `settings` is over 64 KiB. | Shorten it. |
| `request_timeout` | `408` | The body arrived too slowly. For `PATCH` and `DELETE` it must arrive within 5 seconds. | Send smaller requests. |

### The namespace does not allow it

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `namespace_read_only` | `409` | The namespace is [frozen](http-api.md#freezing-a-namespace). | Thaw it first. |
| `namespace_settings_fixed` | `409` | The request would change a setting that is fixed for the namespace's life. | Leave it out, or create another namespace. |
| `attribute_type_change_refused` | `409` | The request gives an attribute another type. | Use a new attribute. |
| `attribute_removal_refused` | `409` | The request removes an attribute. | Leave the attribute unused. |
| `namespace_not_published` | `409` | A schema change or a `write-key` request for a namespace that only `settings` were sent to. | Write the first rows. |
| `namespace_not_writable` | `409` | This namespace was created without the write API. | Write to another namespace. |
| `namespace_not_empty` | `409` | Objects of a deleted namespace remain under the name, or another deletion took this one over. | If another deletion runs, let it finish. Otherwise [delete it again](http-api.md#if-a-deletion-does-not-finish). |
| `namespace_changed` | `409` | The namespace was deleted and created again meanwhile. | Check that the new one is meant, then send the request again. |
| `rejected` | `409` | The writer refused the request when it was to be published, for example because a filter matched over 10,000 documents. | Narrow the filter or split the patches. |
| `idempotency_key_invalid` | `409` | The key expired, belongs to another caller or namespace, or a document in a large batch changed since issuance. | Do not take a new key before you [check the data](#use-an-idempotency-key). |
| `idempotency_key_conflict` | `409` | The key already committed other request bytes. | Take a fresh key for a different write. |
| `idempotency_schema_change` | `409` | A request with a key holds `settings` or an undeclared attribute. | Change the schema first, without a key. |
| `conditional_delete_unsupported` | `409` | The storage cannot delete safely, so nothing was deleted. | Use a [supported storage](cli.md#namespace-deletion-failures). |
| `conditional_put_unsupported` | `409` | The storage does not honor `If-None-Match: *` or `If-Match` on PUT, so the namespace was not created. | Use [another storage](configuration.md#storage). |
| `namespace_layout_old` | `409` | An older, incompatible release wrote the namespace. | [Create it again](upgrades.md#compatibility). |
| `storage_root_old` | `409` | An older, incompatible release wrote the local storage root. | [Create it again](upgrades.md#compatibility). |

### The service cannot do it

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `busy` | `503` | The writer is at a limit, or another process holds the namespace. Nothing was written. | Wait and send it again. |
| `unavailable` | `503` | Storage or the published keys cannot be read, a deletion is running, or the writer is stopping. | Treat a write as [unknown](#retrying-a-write). |
| `outcome_unknown` | `503` | The write had begun, and the writer cannot tell how it ended. | Treat it as [unknown](#retrying-a-write). |
| `hashing_key_mismatch` (needs v0.3.0) | `503` | The writer has a different key from the target namespace. No `Retry-After`. | Restore the original [hashing key](identity.md#the-two-keys) before retrying. |
| `newer_release_required` | `503` | A newer release wrote the namespace. No `Retry-After`. | [Upgrade the writer](upgrades.md#compatibility). |
| `embedding_spend_limit_exceeded` | `503` | The process has used its `limit_microusd` for embedding. No `Retry-After`. | Raise the [limit](configuration.md#embedding), restart, or send the vectors yourself. |
| `embedding_provider_refused` | `424` | The provider refused the model check or answered `401`, `403` or `404` on an embedding request. | Correct the endpoint, model or key in the writer's `[embedding]`. |
| `embedding_text_refused` (needs v0.3.0) | `424` | The provider accepted a short test but refused the text even in [smaller pieces](architecture.md#when-a-model-refuses-a-text-needs-v030). The whole write failed. | Shorten the text, supply a vector or resend the write after the service changes. |

`busy` also comes when a prepared write has waited 10 minutes and its publication has not
begun. If it has begun by then, the answer is `outcome_unknown`. That code also comes when
the publication is no longer in the kept history, or when the namespace was deleted before
the writer could confirm the write. `unavailable` also means that the namespace's current
version or policy is damaged or of an incompatible newer release. For `/admin/status` it
can mean that nothing is published yet.

### When the writer answers `not_found`

- The name is not a [namespace name](http-api.md#routes), or the path does not exist.
- The writer has no `[namespace.write_api]`. Then it takes no documents, and `PATCH` and
  `DELETE` reach only the configured namespace.
- A `PATCH` names a namespace that does not exist.

For an unknown path under `/admin/*` the writer first checks the operator token and its
capacity, so the answer can be `401` or `503 busy`.
