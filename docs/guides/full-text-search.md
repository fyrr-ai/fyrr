# Full-text search

> **In short**
>
> - A `query` searches the text of every row with a full-text index. The
>   lexical lane scores the rows that hold the query's words; a hit's
>   `lexical_score` is that score.
> - `highlights` returns the ranges of the excerpt that matched, and
>   an English analyzer makes `restore` match `restores` and `restoring`.
> - Use `retrieval: "lexical"` with `query_match: "all"` to return only rows
>   that hold every word. `contains` requires words in a string attribute with
>   a `full_text` index.
> - `query_fuzziness` also finds misspelled words.

By default a text query runs the lexical lane and the dense lane together.
The dense lane searches by the embedding of the query. See
[Hybrid search](hybrid-search.md) for how the two rankings combine.
The examples print `lexical_score != null` to show which hits the lexical lane
found: a hit the dense lane found alone has no `lexical_score`.

Start fyrr as in [Test against local storage](testing.md):

```sh
source examples/guides/start
```

## 1. Index the text

Every row's `text` is full-text indexed. The first write also declares a `title`
attribute with a full-text index of its own. Stemming is a setting of the
namespace, the `language` of `[namespace.analyzer]` in the
[configuration](../tuning.md#the-analyzer-of-the-text), and the guides'
configuration sets it to English with no stop words removed; the namespace takes it from the file when its
first write creates it and keeps it for life:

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

## 2. See which rows the words found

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

`restore` holds both words, `deploy` holds `backup`, and `rollback` holds
`restores`, which the stemmer reduces to `restore`. `holidays` holds none; the
dense lane can still return it, because it always returns the nearest rows.

## 3. Require every word

Set `retrieval: "lexical"` for BM25 alone. The reader skips query embedding
and vector search. With `query_match: "all"`, only rows with every word qualify.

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

In a hybrid query, `query_match` narrows only the lexical lane. To require
words across both lanes, use `contains` on an attribute with a `full_text`
index. A hit must meet every condition and pass the caller’s permissions.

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

`all` wants every token of its text and `any` at least one; a condition has
exactly one of them. The text is cut the way the attribute's index cuts it, so
`restoring` and `restore` are the same token here. The tokenizer, the language
and the stop words of an index are its
[analyzer](../tuning.md#analyzer-of-a-full-text-index).

## 4. Find misspelled words

`query_fuzziness` lets a word of the query differ from a word of a row by one or two
edits of a character, or by `"auto"`, which follows the length of the word:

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

[Matching tokens](../http-api.md#matching-tokens) lists the rules.

## 5. Show what matched

The excerpt of a hit is the passage with the most distinct terms of the query.
The terms are the tokens the index cuts, so a passage that holds a stemmed or
folded match is the one returned.

`highlights` adds the ranges of each excerpt that match the query, in the
codepoints of the record, as the excerpt's `start` and `end` are. A matched
token is the one the namespace's analyzer reduces to a token of the query, so
a stemmed match is marked:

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

## 6. Stop

```sh
fyrr_stop
```
