# Test against local storage

> **In short**
>
> - At the end of this guide you have a private fyrr on your machine, a test that writes a
>   document and finds it again, and a command that stops fyrr and deletes its data.
> - fyrr on a `file://` storage root needs no bucket, no Docker and no account.
> - A test that writes, then reads with `consistency: "strong"`, needs no sleep and no
>   retry.

This is the first guide. The other guides start fyrr in the same way.

Local storage is for tests and for one machine. The storage root is a private directory on
a local file system that no other host shares
([configuration](../configuration.md#local-storage)). Use object storage for anything
else.

## Before you start

You need a checkout of the repository and `fyrr` on `PATH`. The quickest way is to
[download the binary](../deployment.md#install-fyrr); you can also [build
it](../quickstart.md#1-build-and-start-toy-embeddings). The guides need no connector.

Run all commands in bash, from the root of the checkout, in one shell. They also use
`curl`, `jq`, `openssl` and Python 3.

## 1. Start fyrr

One script starts everything in a new temporary directory, on free ports:

```sh
source examples/guides/start
```

It starts three processes:

| Process | What it does | Address |
| --- | --- | --- |
| `fyrr writer serve` | Takes documents over the [write API](../http-write.md) and publishes them | `$WRITER` |
| `fyrr reader serve` | Answers searches over the [read API](../http-api.md) | `$READER` |
| Toy embeddings service | Turns text into vectors. It matches words only and is no semantic model. | Internal |

A row that carries its own `vector` makes no call to the toy service.

The script copies [`examples/guides/fyrr.toml`](../../examples/guides/fyrr.toml) into the
new directory. These parts of the configuration matter for a test:

```toml
[storage]
uri = "file:///tmp/a-fresh-directory/index"

[namespace.write_api]
open = true

[[identity.api_keys]]
name = "ann"
key = { env = "READ_KEY" }
readers = ["usr:ann", "grp:engineering"]
```

- **`uri`** is where every object lives.
- **`[namespace.write_api]`** turns on the write API. A **namespace** is a separate set of
  documents, and its first write creates it. With `open = true`, every key that may read
  reads every document.
- **`[[identity.api_keys]]`** are the bearer tokens of the callers. A key without `roles`,
  as here, can only read, and it finds what its `readers` may read ([API
  keys](../identity.md#identityapi_keys)).

The script makes four new keys, exports them to your shell and publishes them with `fyrr
writer keys` before the reader starts:

| Key | Its roles |
| --- | --- |
| `$WRITE_KEY` | `write` |
| `$READ_KEY`, `$BOB_KEY` | `read`, as two different users |
| `$ADMIN_KEY` | `admin`, `write` and `read`. It can also list the namespaces. |

## 2. Write, then read

Send two documents to a new namespace, `testing`. The first write creates it. The writer
answers when the documents are published:

```sh
curl -fsS "$WRITER/v1/namespaces/testing/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"upserts":[
        {"id":"a","text":"The backup job runs at night."},
        {"id":"b","text":"The deploy needs two approvals."}]}'
```

```text
{"upserted":2,"deleted":0}
```

Now search. The reader looks for new versions on an interval, so a default (`cached`) read
can still answer from the version before the write. A `strong` read checks for a new
version first, and its answer includes the write:

```sh
curl -fsS "$READER/v1/namespaces/testing/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"backup","limit":1,"consistency":"strong"}' |
  jq -r '.hits[].root_id'
```

```text
a
```

`root_id` is the `id` of the document that you wrote.

A test compares the answer with what it expects. `jq -e` exits nonzero when its last value
is `false` or `null`, so the command fails when the wrong document comes first:

```sh
curl -fsS "$READER/v1/namespaces/testing/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"deploy approvals","limit":1,"consistency":"strong"}' |
  jq -e '.hits[0].root_id == "b"'
```

```text
true
```

Use `strong` in every test that reads after a write. When nothing new was published, it costs
only one or two small [storage requests](../http-search.md#consistency). On local storage
these are file reads.

## 3. Start every test from nothing

What one test leaves behind must not reach the next. You have two ways:

- **A namespace for each test file.** This is cheap: the first write creates it.
- **A directory for each test run.** This is cleaner: start fyrr again in a new one.

List the namespaces that this directory holds:

```sh
curl -fsS "$READER/v1/namespaces" -H "Authorization: Bearer $ADMIN_KEY" |
  jq -c '.namespaces'
```

```text
["main","testing"]
```

`main` is the namespace of the configuration. The reader needs it to start, so the script
wrote its first document.

## 4. Stop and clean up

`fyrr_stop` lets the writer finish its current write and ends the three processes. Then it
deletes the directory with the storage, the reader's local copies and the logs:

```sh
fyrr_stop
test ! -e "$FYRR_GUIDE_DIR" && echo removed
```

```text
removed
```

The vectors of your test texts stay in the writer's [embedding
cache](../configuration.md#the-vector-cache), by default in
`~/.cache/fyrr/writer-embeddings`.

## Next steps

- [Vector search](vector-search.md): search with vectors from your own model.
- [Full-text search](full-text-search.md): require words, find misspelled ones, show
  matches.
- [Hybrid search](hybrid-search.md): combine several searches into one ranking.
- [Permissions](permissions.md): decide who reads which document.
- [Bulk loading](bulk-loading.md): load many documents in batches.
