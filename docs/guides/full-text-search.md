# Full-text search

> **In short**
>
> - At the end of this guide you can search by words, require all of them, find misspelled
>   ones, show what matched and find exact codes such as `AB-1234`.
> - An English analyzer lets `restore` match `restores` and `restoring`.
> - Use `retrieval: "lexical"` with `query_match: "all"` to get only rows that hold every
>   word.

fyrr searches a text in two ways. The **lexical lane** finds the words of the query. The
**dense lane** finds rows whose vector is near that of the query. By default a text query
uses both ([hybrid search](hybrid-search.md) shows how they combine). This guide is about
the lexical lane.

A hit that the lexical lane found has a `lexical_score`. The examples print
`lexical_score != null` to show which hits these are.

Start fyrr as in [Test against local storage](testing.md), which also lists what you need:

```sh
source examples/guides/start
```

## 1. Index the text

fyrr builds a full-text index of the `text` of every row. This first write also declares
an attribute `title` with a full-text index of its own, and adds four articles:

```sh
curl -fsS "$WRITER/v1/namespaces/articles/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"attributes":{"title":"string"},
                   "attribute_indexes":{"title":{"full_text":true}}},
       "upserts":[
         {"id":"restore","title":"Restoring a backup",
          "text":"To restore a backup, run the restore job and verify the checksum."},
         {"id":"deploy","title":"Deploy checklist",
          "text":"Before a deploy, check that the last backup succeeded."},
         {"id":"rollback","title":"Rolling back a deploy",
          "text":"A rollback restores the previous release, not the data."},
         {"id":"holidays","title":"Holiday calendar",
          "text":"Offices are closed on public holidays."}]}'
```

```text
{"upserted":4,"deleted":0}
```

An **analyzer** cuts a text into words and reduces them, so that `restores` and `restore`
are the same. The guides' configuration sets it to English and removes no stop words. It
is the `language` of `[namespace.analyzer]`
([configuration](../tuning.md#the-analyzer-of-the-text)). A namespace takes it from the
file when its first write creates it, and keeps it for life.

## 2. See which rows the words found

Search for two words. Each output line shows a row and whether the lexical lane found it:

```sh
curl -fsS "$READER/v1/namespaces/articles/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","consistency":"strong",
       "fields":{"scores":true}}' |
  jq -c '.hits[] | [.root_id, .lexical_score != null]'
```

```text
["restore",true]
["deploy",true]
["rollback",true]
["holidays",false]
```

- `restore` holds both words.
- `deploy` holds `backup`.
- `rollback` holds `restores`, which the analyzer reduces to `restore`.
- `holidays` holds neither. It comes from the dense lane, which always returns the nearest
  rows.

## 3. Require every word

Two settings make the search strict:

- `retrieval: "lexical"` uses only the words, ranked by BM25. The query is not embedded.
- `query_match: "all"` returns only rows that hold every word.

```sh
curl -fsS "$READER/v1/namespaces/articles/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","retrieval":"lexical","query_match":"all",
       "consistency":"strong",
       "fields":{"scores":true}}' |
  jq -c '.hits[] | [.root_id, .lexical_score != null]'
```

```text
["restore",true]
```

In a hybrid search, `query_match` narrows only the lexical lane, so the dense lane can
still return other rows. To require words whichever lane finds the row, use `contains` on
an attribute with a `full_text` index. This search returns only rows whose title holds
both words:

```sh
curl -fsS "$READER/v1/namespaces/articles/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"backup","consistency":"strong",
       "contains":[{"attribute":"title","all":"restoring backup"}]}' |
  jq -r '.hits[].root_id'
```

```text
restore
```

- **Exactly one of `all` and `any`.** `all` wants every word of its text, `any` at least
  one.
- **Several conditions.** A hit must meet every one, and pass the caller's permissions.
- **Word forms.** The text is cut as the index of the attribute cuts it, so `restoring`
  and `restore` are the same here. Each index can have its own
  [analyzer](../tuning.md#analyzer-of-a-full-text-index).

## 4. Find misspelled words

`query_fuzziness` lets a word of the query differ from a word of a row by a few
characters. Use `1` or `2` edits, or `"auto"`, which allows more edits for longer words.
This query is misspelled, and the output shows only the hits of the lexical lane:

```sh
curl -fsS "$READER/v1/namespaces/articles/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"holidey","query_fuzziness":"auto","consistency":"strong",
       "fields":{"scores":true}}' |
  jq -c '.hits[] | select(.lexical_score != null) | .root_id'
```

```text
"holidays"
```

[Matching tokens](../http-search.md#matching-tokens) lists the rules.

## 5. Show what matched

By default, a hit has an excerpt: the passage with the most different words of the query.
Word forms count, so a passage with `restores` can be chosen for `restore`.

`highlights` adds the ranges of the excerpt that match, so that you can mark them. The
numbers count Unicode codepoints from the start of the row's `text`, like the `start` and
`end` of the excerpt. The `jq` program below subtracts `start` to cut the matched words
out of the excerpt:

```sh
curl -fsS "$READER/v1/namespaces/articles/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore backup","limit":1,"consistency":"strong",
       "fields":{"highlights":true}}' |
  jq -c '.hits[0].excerpt as $e |
         [$e.highlights[] | $e.text[(.[0] - $e.start):(.[1] - $e.start)]]'
```

```text
["restore","backup","restore"]
```

An excerpt marks at most 100 ranges.

## 6. Find exact codes

A search for a part number, an error code or a ticket needs care. The analyzer cuts `AB-1234`
into two words, `ab` and `1234`, and a normal search finds rows with either. This namespace
has three parts. It stores each code in the text and in an attribute `sku`, and it keeps the
positions of the words (`fts_positions`):

```sh
curl -fsS "$WRITER/v1/namespaces/parts/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"fts_positions":true,"attributes":{"sku":"string"}},
       "upserts":[
         {"id":"hinge","sku":"AB-1234","text":"Order the hinge AB-1234."},
         {"id":"screw","sku":"AB-9999","text":"Order the screw AB-9999."},
         {"id":"plate","sku":"XY-1234","text":"Order the plate XY-1234."}]}'
echo
curl -fsS "$READER/v1/namespaces/parts/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"AB-1234","retrieval":"lexical","consistency":"strong"}' |
  jq -c '[.hits[].root_id] | sort'
```

```text
{"upserted":3,"deleted":0}
["hinge","plate","screw"]
```

**When the code has a field of its own, filter by it.** The comparison is exact, also in
upper and lower case. This is the best way, and it works in every namespace:

```sh
curl -fsS "$READER/v1/namespaces/parts/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"AB-1234","consistency":"strong",
       "filter":{"field":"sku","op":"eq","value":"AB-1234"}}' |
  jq -c '[.hits[].root_id]'
```

```text
["hinge"]
```

**When the code stands only in the text, ask for a phrase:** its words next to each other, in
this order. **A phrase is not an exact match:** this one also finds `ab 1234` and `AB 1234`. If
that matters, compare the text of each hit in your program. You can set `fts_positions` only
when the namespace is created:

```sh
curl -fsS "$READER/v1/namespaces/parts/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"AB-1234","consistency":"strong","phrase":{"text":"AB-1234"}}' |
  jq -c '[.hits[].root_id]'
```

```text
["hinge"]
```

## 7. Stop

This stops fyrr and deletes its directory:

```sh
fyrr_stop
```

## Next steps

- [Hybrid search](hybrid-search.md): combine words with meaning.
- [Matching tokens](../http-search.md#matching-tokens): phrases, weights for several
  attributes and all rules of this page.
- [Analyzer](../tuning.md#the-analyzer-of-the-text): other languages and tokenizers.
