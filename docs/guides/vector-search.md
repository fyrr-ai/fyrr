# Vector search

> **In short**
>
> - At the end of this guide you have a namespace with your own vectors. You can search it
>   by distance, filter it, and compare it exactly.
> - A search with a `vector` makes no embedding call.
> - The first write chooses how distance is measured (`dense_metric`). It is fixed for the
>   life of the namespace.

Use this guide when your vectors come from your own model. If fyrr should compute them,
send text instead: the `[embedding]` provider then embeds your rows and your queries
([hybrid search](hybrid-search.md)).

Start fyrr as in [Test against local storage](testing.md), which also lists what you need:

```sh
source examples/guides/start
```

## 1. Create a namespace for your vectors

The first write creates the namespace `vectors`. Its `settings` hold the name of your
model, how many numbers a vector has (a multiple of 8) and which attributes a row may have.
You bring the vectors, so the name is only a label. The same request writes three rows:

```sh
curl -fsS "$WRITER/v1/namespaces/vectors/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"embedding":{"model":"my-model","dimensions":8},
                   "attributes":{"kind":"string"}},
       "upserts":[
         {"id":"short","text":"short","kind":"a","vector":[1,0,0,0,0,0,0,0]},
         {"id":"long","text":"long","kind":"b","vector":[4,2,0,0,0,0,0,0]},
         {"id":"side","text":"side","kind":"a","vector":[0,1,0,0,0,0,0,0]}]}'
```

```text
{"upserted":3,"deleted":0}
```

- **Fixed for life:** the model and its dimensions, the [metric](#3-choose-the-metric), the
  named vectors and the language of the text. Look at the [whole
  list](../tuning.md#what-is-fixed) before you create a real namespace.
- **Every vector must fit.** It has as many numbers as `dimensions` says. fyrr stores them in
  16 bits by default, so none may be above 65,504 or below -65,504, and not all may round to
  zero. Otherwise the write is `400 vector_invalid`.
- **Every row has a `text`.** A hit returns it. fyrr does not embed it when the row has a
  vector.
- **A row can have more vectors,** for example of its title or of an image. The namespace
  declares them as [named vector attributes](../tuning.md#namespacevectors), and a search
  names the one it reads.

## 2. Search by vector

Send a vector instead of a text. The nearest rows come first:

```sh
curl -fsS "$READER/v1/namespaces/vectors/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"vector":[1,0,0,0,0,0,0,0],"limit":3,"consistency":"strong"}' |
  jq -r '.hits[].root_id'
```

```text
short
long
side
```

`root_id` is the `id` of the row. A search with only a `vector` compares distances and
matches no words. A vector that does not fit is
`400 invalid_argument`.

### Add a text without changing the order

You can send a text next to the vector, for example to get an excerpt that fits the
question. By default the words then count in the ranking too. Set `retrieval: "vector"` to
rank by distance alone. Also turn off the [reranker](../http-search.md#reranking), an outside
model that reorders the hits if the namespace has one.

This query has the word `side`, but the row `side` stays last. The output shows that each
hit has a distance and none has a score for words:

```sh
curl -fsS "$READER/v1/namespaces/vectors/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"side","vector":[1,0,0,0,0,0,0,0],"retrieval":"vector",
       "rerank":{"enabled":false},"fields":{"scores":true},"consistency":"strong"}' |
  jq -c '.hits[] | [.root_id, .distance != null, .lexical_score != null]'
```

```text
["short",true,false]
["long",true,false]
["side",true,false]
```

### Search by text instead

Without a `vector`, `retrieval: "vector"` embeds the text of the query. This needs a live
embedding model that matches the namespace. If the embedding fails, the [search
fails](../http-search.md#retrieval).

## 3. Choose the metric

The metric decides what "near" means. Use the one that your model was trained for:

| `dense_metric` | Ranks by |
| --- | --- |
| `cosine` (default) | The direction of the vectors. Their length does not matter. |
| `dot` | The dot product. Direction and length both count. |
| `squared_l2` | The squared Euclidean distance |

To see the difference, create a second namespace with the same rows and
`dense_metric: "dot"`:

```sh
curl -fsS "$WRITER/v1/namespaces/vectors-dot/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"embedding":{"model":"my-model","dimensions":8},
                   "dense_metric":"dot"},
       "upserts":[
         {"id":"short","text":"short","vector":[1,0,0,0,0,0,0,0]},
         {"id":"long","text":"long","vector":[4,2,0,0,0,0,0,0]},
         {"id":"side","text":"side","vector":[0,1,0,0,0,0,0,0]}]}'
```

```text
{"upserted":3,"deleted":0}
```

Search it with the same vector as before:

```sh
curl -fsS "$READER/v1/namespaces/vectors-dot/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"vector":[1,0,0,0,0,0,0,0],"limit":3,"consistency":"strong"}' |
  jq -r '.hits[].root_id'
```

```text
long
short
side
```

`short` and `long` point in almost the same direction. With `cosine`, `short` was first
because its direction matches exactly. With `dot`, `long` wins because it is longer.

The [namespace report](../http-api.md#namespace-report) shows the metric of a namespace in
`settings.dense_metric`. To change it, write the rows into a new namespace.

## 4. Filter and scan exactly

A `filter` narrows the rows by an attribute. fyrr applies it before the ranking, together
with the caller's permissions, so all hits qualify. This search finds only rows of kind
`b`:

```sh
curl -fsS "$READER/v1/namespaces/vectors/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"vector":[1,0,0,0,0,0,0,0],"limit":3,"consistency":"strong",
       "filter":{"field":"kind","op":"eq","value":"b"}}' |
  jq -r '.hits[].root_id'
```

```text
long
```

A vector index is approximate: it looks at a part of the namespace. Set `exact: true` to
compare every row that passes the filter and the caller's permissions. An exact search may
compare at most 100,000 rows ([limits](../limits.md)):

```sh
curl -fsS "$READER/v1/namespaces/vectors/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"vector":[0,1,0,0,0,0,0,0],"limit":1,"exact":true,"consistency":"strong"}' |
  jq -r '.hits[].root_id'
```

```text
side
```

To measure how closely the index agrees with an exact search on your own data, use
[recall](../http-search.md#recall).

## 5. Stop

This stops fyrr and deletes its directory:

```sh
fyrr_stop
```

## Next steps

- [Hybrid search](hybrid-search.md): combine vectors with words.
- [Bulk loading](bulk-loading.md): load many vectors in batches.
- [Filters](../mcp-tools.md#filters): all operators of `filter`.
- [Tune vector search](../performance.md#tune-vector-search-for-a-namespace): balance speed and
  recall.
