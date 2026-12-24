# Hybrid search with fusion

> **In short**
>
> - At the end of this guide you can combine word search, vector search and several
>   queries into one ranking, and let a number such as page views count in it.
> - A text `query` is already a hybrid search: fyrr looks for its words and for its
>   meaning.
> - `queries` or `sub_queries` with `fusion` join several searches. `boosts` add an
>   attribute to the score.

One way to search is rarely enough. Words find the document that says `backup`. A vector
finds the one that says `restore the archive`. fyrr calls the two ways **lanes**: the
lexical lane and the dense lane. It joins their results into one score, which is called
**fusion**.

The vectors here come from the toy service of the quickstart, which matches words only. So
the dense lane is weaker than with a real model, but everything works the same.

Start fyrr as in [Test against local storage](testing.md), which also lists what you need:

```sh
source examples/guides/start
```

## 1. Write some documents

Write four documents with a number of `views`, which step 4 and step 5 use:

```sh
curl -fsS "$WRITER/v1/namespaces/handbook/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"attributes":{"views":"int"}},
       "upserts":[
         {"id":"restore","views":3,
          "text":"To restore a backup, run the restore job and verify the checksum."},
         {"id":"deploy","views":900,
          "text":"Before a deploy, check that the last backup succeeded."},
         {"id":"rollback","views":40,
          "text":"A rollback returns production to the previous release."},
         {"id":"holidays","views":5,
          "text":"Offices are closed on public holidays."}]}'
```

```text
{"upserted":4,"deleted":0}
```

## 2. See both lanes

`fields.scores` adds the raw score of each lane to a hit: `lexical_score` from the words
and `distance` from the vectors. A lane that did not find the hit leaves its field out.
The output shows the `id` of each hit, then whether the lexical and the dense lane found
it:

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","consistency":"strong","fields":{"scores":true}}' |
  jq -c '.hits[] | [.root_id, .lexical_score != null, .distance != null]'
```

```text
["restore",true,true]
["deploy",true,true]
["holidays",false,true]
["rollback",false,true]
```

The `score` of a hit is the fused score. `retrieval.dense_weight` of the namespace says
how much the dense lane counts against the lexical one. It is 0.5 by default
([retrieval settings](../tuning.md#namespaceretrieval)).

**With vectors of your own,** send the text and the vector of the question together:
`{"query":"restore backup","vector":[…]}`. The lexical lane takes the text and the dense lane
your vector, so fyrr embeds nothing.

## 3. Fuse several searches

People ask the same thing in different words. `queries` takes 2 to 16 texts in one
request:

- **Without `fusion`**, the hits of the searches are interleaved: the best of each, then
  the second of each, and so on.
- **With `fusion`**, you get one ranking. A document that several searches rank high comes
  first.

The method is reciprocal rank fusion (`rrf`):

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"queries":["restore backup","deploy release"],"limit":4,
       "fusion":{"method":"rrf"},"consistency":"strong"}' |
  jq -c '[.hits[].root_id]'
```

```text
["deploy","restore","rollback","holidays"]
```

A document scores the sum of `weight / (rank_constant + rank)` over the searches that
return it. `rank` counts from 1 in each search. You can change two numbers:

- **`weights`** has one number for each search, in the order of the request.
- **`rank_constant`** is 60 by default. A larger number makes the difference between ranks
  smaller.

Give the second search more weight, and its results lead:

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"queries":["restore backup","deploy release"],"limit":4,
       "fusion":{"method":"rrf","weights":[1,5]},"consistency":"strong"}' |
  jq -c '[.hits[].root_id]'
```

```text
["rollback","deploy","holidays","restore"]
```

### Fuse words and vectors yourself

You can also choose the lane of each search with `sub_queries` and `retrieval`. The first
search here uses only words, the second only vectors, so only the second embeds the text.
Both read the same published version. A [reranker](../http-search.md#reranking) is an outside
model that reorders hits. It is off here, so that the fusion sees the original ranks:

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"sub_queries":[
         {"query":"restore backup","retrieval":"lexical","limit":2},
         {"query":"restore backup","retrieval":"vector","limit":4}],
       "fusion":{"method":"rrf"},"rerank":{"enabled":false},"consistency":"strong"}' |
  jq -c '[.hits[].root_id]'
```

```text
["restore","deploy","holidays","rollback"]
```

## 4. Give each search its own filter and limit

`sub_queries` takes 1 to 16 searches, each with its own `filter` and `limit`. The filters
of the request and the caller's permissions apply to every one of them.

This request fuses the best of all documents with the best of the popular ones (`views` of
100 or more):

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"sub_queries":[
         {"query":"restore backup","limit":3},
         {"query":"restore backup","limit":3,
          "filter":{"field":"views","op":"gte","value":100}}],
       "fusion":{"method":"rrf"},"limit":4,"consistency":"strong"}' |
  jq -c '[.hits[] | [.root_id, .query_index]]'
```

```text
[["deploy",1],["restore",0],["holidays",0]]
```

The number after each document is its `query_index`: the search that added the most to its
score, counted from 0.

If the namespace has a reranker, it reorders the candidates of every search before the
fusion ([fusion and reranking](../http-search.md#fusion-and-reranking)). These examples
have none.

## 5. Boost by a number

A document that many people read may deserve a place above a slightly better match.
`boosts` add to the score of each document. The two searches below are the same, first
without and then with a boost by `views`:

```sh
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","limit":4,"consistency":"strong"}' |
  jq -c '[.hits[].root_id]'
curl -fsS "$READER/v1/namespaces/handbook/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","limit":4,"consistency":"strong",
       "boosts":[{"function":"attribute","attribute":"views",
                  "weight":0.5,"midpoint":100}]}' |
  jq -c '[.hits[].root_id]'
```

```text
["restore","deploy","holidays","rollback"]
["deploy","restore","rollback","holidays"]
```

An `attribute` boost adds `weight × x / (x + midpoint)` for a number `x`:

- At the `midpoint` it adds half of the `weight`. For large numbers it comes close to the
  whole `weight`. A negative number counts as 0.
- The score without a boost lies between 0 and 1. A weight of 0.5 adds at most 0.5. A
  weight of 1 can outweigh relevance.
- Only documents that the lanes already found can be boosted.
- You cannot send `boosts` with `sub_queries`, or with `queries` and `fusion` ([what goes
  together](../http-search.md#what-goes-together)).

A `recency` boost does the same for a `datetime` attribute.

## 6. Stop

This stops fyrr and deletes its directory:

```sh
fyrr_stop
```

## Next steps

- [Fusion and reranking](../http-search.md#fusion-and-reranking): every option, and how to
  use a reranker.
- [Boosts](../http-search.md#boosts): boost recent documents.
- [Permissions](permissions.md): decide who reads which document.
- [Retrieval settings](../tuning.md#namespaceretrieval): change the defaults of a namespace.
