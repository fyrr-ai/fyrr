# Bulk loading

> **In short**
>
> - At the end of this guide you have loaded 12 rows in three batches, repeated one,
>   replaced a group and counted the result.
> - Declare the schema first, then send the rows in batches. A batch is one request,
>   published whole or refused whole.
> - An answer can get lost on the way. With an [idempotency
>   key](../http-write.md#use-an-idempotency-key) in the request, you can send the batch
>   again safely.

The writer answers each request when its rows are published. So after the last answer, a
`strong` read sees the whole load.

Start fyrr as in [Test against local storage](testing.md), which also lists what you need:

```sh
source examples/guides/start
```

## 1. Declare the schema first

A request with only `settings` creates the namespace. The rows of this guide carry their
own vectors of 8 numbers, so the settings name the dimensions. They also declare a number
`batch`, to tell the batches apart:

```sh
curl -fsS "$WRITER/v1/namespaces/bulk/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"embedding":{"model":"my-model","dimensions":8},
                   "attributes":{"batch":"int"}}}'
```

```text
{"upserted":0,"deleted":0}
```

You can add attributes later. You cannot change the type of an attribute or remove one
([changing the schema](../http-write.md#changing-the-schema)).

## 2. Send the rows in batches

Keep the rows in a file with one JSON object per line (JSON Lines). The commands below
make such a file with 12 rows, let `split` cut it into parts of four, and send each part
as one request:

```sh
rows="$FYRR_GUIDE_DIR/rows"
mkdir "$rows"
seq 1 12 | jq -c '{id: "row-\(.)", text: "Row number \(.)", batch: ((. - 1) / 4 | floor),
                   vector: [., 1, 0, 0, 0, 0, 0, 0]}' >"$rows/all.jsonl"
split -l 4 "$rows/all.jsonl" "$rows/part-"
for part in "$rows"/part-*; do
  jq -cs '{upserts: .}' "$part" |
    curl -fsS "$WRITER/v1/namespaces/bulk/documents" \
      -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
      --data-binary @-
  echo
done
```

```text
{"upserted":4,"deleted":0}
{"upserted":4,"deleted":0}
{"upserted":4,"deleted":0}
```

**To load fast,** use large batches first. A request is at most 50,000 rows and
256 MiB. A single-text row is at most 1 MiB, with at most 16 KiB of text
([request limits](../http-write.md#request-limits)). For a longer document, use
[sections](../http-write.md#sections-needs-v030) in one row (needs v0.3.0).
If a row exceeds that limit with section text included, first publish a small
document in the namespace and declare all attributes. An administrator with
`write` and `admin` for the namespace and no `sources` restriction must get an
idempotency key and submit the large batch with the same API key. Omit settings
and filter writes from that batch.
To load more documents, send several batches at the same time, and never the same `id`
in two of them. The writer takes 8 requests at a time and answers a ninth with `503 busy`.

**Set the timeout of your HTTP client above 10 minutes.** A write can wait that long behind
[maintenance](../operations.md#maintenance-and-waiting-writes). The Python and TypeScript
clients of fyrr stop after 30 seconds by default, and you then do not know whether the batch
was written.

**What a load costs.** fyrr embeds the text of each row that has no `vector`, unless it is
in the [cache](../configuration.md#the-vector-cache). The same goes for each [vector
attribute](../tuning.md#namespacevectors) with `from`. One call to the `[embedding]`
service takes `batch_size` texts (32 by default) and counts as `max_call_microusd` against
your [spending limit](../configuration.md#the-spending-limit). So a million new texts need
a `limit_microusd` of at least 31,250 × `max_call_microusd`. When the limit is used up,
the write fails with `503 embedding_spend_limit_exceeded`.

## 3. Count what arrived

`aggregate` counts documents exactly. With `strong`, the count includes every write that
was answered. Count the rows of each batch:

```sh
curl -fsS "$READER/v1/namespaces/bulk/aggregate" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"group_by":["batch"],"aggregations":[{"op":"count"}],"consistency":"strong"}' |
  jq -c '.groups[] | [.key[0], .values[0]]'
```

```text
[0,4]
[1,4]
[2,4]
```

Each line is a batch number and its count.

## 4. Repeat a batch with a single sender

You may want to send a batch again, for example after you fixed its rows. An upsert
replaces the document with the same `id`, so nothing is stored twice. Send the first batch
again and count:

```sh
jq -cs '{upserts: .}' "$rows/part-aa" |
  curl -fsS "$WRITER/v1/namespaces/bulk/documents" \
    -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
    --data-binary @-
echo
curl -fsS "$READER/v1/namespaces/bulk/aggregate" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"aggregations":[{"op":"count"}],"consistency":"strong"}' |
  jq -c '.groups[0].values[0]'
```

```text
{"upserted":4,"deleted":0}
12
```

There are still 12 documents. This was safe because the first batch was confirmed and
nobody else writes these IDs.

**With several senders, a repeat can lose data.** The last request that is published wins,
so an old batch can overwrite a newer change. To avoid that:

- load a namespace from one sender, or
- guard each row with a [condition](../http-write.md#conditions).

**Be ready for a lost answer.** An [idempotency
key](../http-write.md#use-an-idempotency-key) makes a batch safe to repeat:

1. Send a small first batch without a key. The writer gives keys only after that.
2. Right before each further batch, get a new key from the writer:
   `POST /v1/namespaces/{namespace}/write-key`. Send it with the batch as `idempotency_key`.
3. If no answer comes, repeat the same request with the same key at once. fyrr applies it only
   once. A key that you add only to the repeat does not help.

A key expires when more than 16 other writes with a key succeed after you got it.
For a large sectioned row, a change to any document in the batch can also make
the writer refuse the whole batch. On `409 idempotency_key_invalid`, check the
stored rows and readers before starting a new write. Never replace the key
automatically.

## 5. Replace a group

To reload a group, delete it and write its new rows in one request. No reader then sees it
half done. `delete_where` deletes every document that matches a filter, before anything
else in the request applies. It needs a key with the role `admin` besides `write`:

```sh
curl -fsS "$WRITER/v1/namespaces/bulk/documents" \
  -H "Authorization: Bearer $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"delete_where":{"field":"batch","op":"eq","value":2},
       "upserts":[
         {"id":"row-9","text":"Row number 9, loaded again","batch":2,
          "vector":[9,2,0,0,0,0,0,0]}]}'
echo
curl -fsS "$READER/v1/namespaces/bulk/aggregate" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"group_by":["batch"],"aggregations":[{"op":"count"}],"consistency":"strong"}' |
  jq -c '.groups[] | [.key[0], .values[0]]'
```

```text
{"upserted":1,"deleted":0,"delete_where_matched":4}
[0,4]
[1,4]
[2,1]
```

The filter matched all four documents of batch 2, including `row-9`. The upsert then wrote
`row-9` again. `deleted` is zero because it counts only IDs named in `deletes`.

A filter that matches more than 10,000 documents is refused, and nothing changes
(`409 rejected`). Reload a larger group in parts.

## 6. After the load

You build no index by hand. The writer builds the indexes with the first rows and adds
later rows to them. `fyrr writer serve` merges and compacts them when needed
([maintenance](../operations.md#maintenance-and-retention)).

- **The first search can be slow,** because the reader still copies the new files to its
  disk. [Prewarm](../http-api.md#prewarm) starts that before the first search comes.
- **An attribute that you declare later** has no index at first. Until it is built, a
  filter on it reads every row. The answer is correct, but slower. For a string attribute,
  the [namespace report](../http-api.md#namespace-report) shows `"pending":true` until then.

## 7. Stop

This stops fyrr and deletes its directory:

```sh
fyrr_stop
```

## Next steps

- [Write documents over HTTP](../http-write.md): every field and limit of a write.
- [Retrying a write](../http-write.md#retrying-a-write): what to do after each error or a lost
  answer.
- [Conditions](../http-write.md#conditions): change a row only when it is in the expected
  state.
- [Maintenance and retention](../operations.md#maintenance-and-retention): keep a large
  namespace fast.
