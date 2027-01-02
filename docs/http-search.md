# Search over HTTP

> **In short**
>
> - Send a search to `POST /v1/namespaces/{namespace}/query`. A `query` of words is enough:
>   fyrr matches the words and the meaning, and returns only what the caller may read.
> - Every other field is optional. [Find what you need](#find-what-you-need) leads from a
>   goal to its field.
> - Two more routes work on the same documents: [`aggregate`](#aggregate) counts and groups,
>   and [`recall`](#recall) measures the vector index.
> - [HTTP JSON API](http-api.md) covers the other routes, keys, limits and
>   [error codes](http-api.md#errors).

## Your first search

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"unknown contract major","limit":5}'
```

The answer holds the hits, best first, and `metadata` about the request:

```json
{
  "hits": [
    {
      "source_id": "jira-eng",
      "root_id": "ENG-1042",
      "record_id": "ENG-1042#0",
      "revision": "rev-2026-09-30T09:41:12.512Z",
      "source_uri": "https://acme.atlassian.net/browse/ENG-1042",
      "source_type": "jira.issue",
      "title": "Reader rejects unknown contract majors",
      "author": "Ada Novak",
      "team": "Platform",
      "project": "ENG",
      "status": "In Progress",
      "labels": ["contracts", "fail-closed"],
      "created_at": "2026-09-28T07:15:00Z",
      "updated_at": "2026-09-30T09:41:12.512000Z",
      "score": 0.8125,
      "excerpt": {
        "text": "Readers must refuse an unknown major version before reading the body.",
        "start": 0,
        "end": 69
      },
      "content": null
    }
  ],
  "metadata": {
    "schema_version": "4.3",
    "publication_id": "pub-000042",
    "committed_at": "2026-09-30T10:01:30Z",
    "degraded": [],
    "stale_version": false,
    "omitted_bytes": 0,
    "telemetry": {
      "cache": "cold",
      "queue_wait_ms": 0,
      "unindexed_rows_scanned": 128,
      "s3_requests": 3,
      "s3_bytes": 40960
    }
  }
}
```

- **`root_id`** with `source_id` names the document. **`record_id`** names the matching
  *record*: a long document is stored as several records.
- **`record_uri`** opens the matching record when the source provides a link (needs
  v0.3.0). Otherwise cite **`source_uri`**, the document link. Pass `source_uri` to
  [`fetch` by URI](mcp-tools.md#fetch). Each fetched record can have its own `record_uri`.
- **`score`** orders the hits of one answer. Do not compare it between requests.
- **`degraded`** names a part of the search that failed, such as `dense` when the query
  could not be embedded. The hits then come from the other part.
- [Response metadata](mcp-tools.md#response-metadata) explains the rest of `metadata`.

The other examples on this page show only the JSON body. Their vectors are cut to two
numbers. A real one has the dimensions of the namespace.

## Find what you need

| What you want | Field or section |
| --- | --- |
| Search by words and meaning | `query` alone, as above |
| Search by words only | [`retrieval: "lexical"`](#retrieval) |
| Search by vectors only | [`retrieval: "vector"`](#retrieval), or a `vector` without `query` |
| Compare with every vector instead of using the index | [`exact: true`](mcp-tools.md#search) |
| Find documents you wrote or issues assigned to you | [`me`](mcp-tools.md#find-your-own-documents-needs-v030) set to `"author"` or `"assignee"` (needs v0.3.0) |
| Return only some documents | [`filter`](mcp-tools.md#filters), or the shorter `sources`, `projects`, `authors` and dates of [`search`](mcp-tools.md#search) |
| Require all words, a phrase or a prefix | [Matching tokens](#matching-tokens) |
| Find misspelled words | [`query_fuzziness`](#misspelled-words) |
| Search a title or another attribute | [`query_attributes`](#search-other-attributes) |
| Move newer or popular documents up | [`boosts`](#boosts) |
| Spread the hits over authors, projects or another value | [`caps`](#grouping-and-caps) |
| Get every matching part of a document | [`group_documents: false`](#grouping-and-caps) |
| Run several searches in one request | `queries` for several texts, [`sub_queries`](#sub-queries) when each needs its own filter |
| Merge several searches into one ranking | [`fusion`](#fusion-and-reranking) |
| Switch the reranker off, or choose what it scores | [`rerank`](#reranking) |
| Get attributes, raw scores or highlights | [`fields`](#returned-fields) |
| See your own write at once | [`consistency: "strong"`](#consistency) |
| See why a hit ranked where it did | [`fields.scores`](#returned-fields), then [`diagnostics`](#executed-search-path) |
| List documents without a search | [`order_by`](mcp-tools.md#ordering-a-listing) |
| Count or group documents | [`aggregate`](#aggregate) |
| Check how much the vector index misses | [`recall`](#recall) |

## Rules for every request

The body takes every argument of the MCP [`search`](mcp-tools.md#search) tool, which
describes `query`, `queries`, `vector`, `limit`, `output` and the filters. This page
describes the fields that only the JSON route has, and `phrase`, which both have.

- **Your own documents (needs v0.3.0).** Send `{"me":"assignee","order":"updated_at"}`
  with an OIDC access token for a [signed-in user](http-users.md).
  The filter applies to every sub-query. An API key or a person without a linked
  account in the requested sources gets HTTP `400` with
  `{"error":"me_requires_linked_account"}`.
- **HTTP only.** `/mcp` refuses the fields of this page except `phrase`, `query_match` and `cursor`. `fetch` over HTTP
  takes `consistency`, but none of the others.
- **`null` means the default** for every optional field at the top level of the body.
- **A wrong request answers `400 invalid_argument`:** an unknown field or value, a number
  out of range, or two fields that do not go together. When the reader can name the field,
  `member` in [the error](http-api.md#errors) does.
- **Permissions always apply.** No field on this page returns a document that the caller
  may not read. Such a document is left out without an error.
- The [write API](http-write.md#document-metadata-needs-v030) accepts `author`, `project`
  and `updated_at` (needs v0.3.0). Use `filter` for your own [attributes](tuning.md#namespaceattributes).
  Connector labels apply only to connector documents.

### What goes together

A request is one of four kinds. This table shows which fields each kind accepts:

| Field | One `query` or `vector` | `queries` | `sub_queries` | Listing, without a search |
| --- | --- | --- | --- | --- |
| `consistency`, `fields` | Yes | Yes | Yes | Yes |
| `retrieval`, `vector_attribute` | Yes | Yes | Inside each sub-query | No |
| `exact` | Yes | Yes | No | No |
| [`order: "updated_at"`](mcp-tools.md#search) | Yes | No | No | Yes |
| [`order_by`, `offset`](mcp-tools.md#ordering-a-listing) | No | No | No | Yes |
| `query_match`, `query_fuzziness`, `query_attributes` | With `query` | Except `identifier` | No | No |
| `cursor` | With [`identifier`](#every-use-of-a-name) | No | No | No |
| `contains`, `phrase` | Yes | Yes | No | No |
| `boosts` | Yes | Without `fusion` | No | No |
| `caps`, `group_documents: false` | Yes | No | No | No |
| `fusion` | With `query` and without `retrieval` | Yes | Yes | No |
| `rerank` | Yes | Yes | Yes | Only `{"enabled":false}` |
| `diagnostics: true` | Yes | No | No | No |

## Returned fields

`fields` chooses what a hit returns besides its document fields:

```json
{"query":"backup","fields":{"include":["price","vector"],"scores":true}}
```

| Member | Effect |
| --- | --- |
| `include` | Returns the [typed attributes](tuning.md#namespaceattributes) you name, at least one. `vector` returns the row's vector as an array of numbers. |
| `exclude` | Returns every typed attribute except these. `[]` returns all of them. |
| `scores` | `true` adds the [raw scores](#raw-scores) `lexical_score` and `distance`. |
| `highlights` | `true` marks the [matching words](#highlights) of each excerpt. |
| `snippet` | `true` shows [which field and spelling matched](#matching-field) (needs v0.3.0). |

- Send `include` or `exclude`, not both.
- `include` refuses a name that the namespace does not declare. `exclude` ignores it.
- `exclude` never returns the vector. Only `include` does.

### Attributes in a hit

A filter does not return the attribute it tests. This request finds documents whose
attribute `team` is `sales`, and returns that attribute:

```json
{"query":"blue","filter":{"field":"team","op":"eq","value":"sales"},"fields":{"include":["team"]}}
```

The hit gets an object `attributes`. An attribute that the document does not set is
`null`. Values have the JSON type of the attribute:

| Type | In the answer |
| --- | --- |
| `datetime` | An RFC 3339 string |
| `uint` | A number |
| `uuid` | 8-4-4-4-12 hexadecimal digits |
| `bytes` | base64 |
| An array | A JSON array of its elements |

The reader reserves memory for these values, for every hit and also for a row that two
searches return. When there is not enough, it answers `503 busy`. Ask for fewer hits or
fields.

### Raw scores

`lexical_score` is the score from the words, and `distance` is the distance between the
vectors. A hit that the word search did not find has no `lexical_score`. A hit that the
vector search did not find has no `distance`. The final `score` is always there.

### When the excerpt shows the beginning

If `excerpt.head_only` is `true` (needs v0.3.0), the excerpt shows the beginning
and the record continues. No word of the query that found this hit matched the
record text after analysis. With several queries, `query_index` identifies that
query, including after [fusion](#fuse-several-searches). Use `fetch` to read on.
You get this flag even without requesting highlights.

The same rule applies when `query_fuzziness` found only similar spellings or there
are no query words, as with a vector alone or a listing with `order: "updated_at"`.
The field is absent if the excerpt contains the entire record or any word matches,
even when the excerpt cuts the matching word short.

### Highlights

`excerpt.highlights` lists the ranges of the excerpt that match the query, as
`[start, end)`. They count Unicode codepoints of the record, as the excerpt's `start` and
`end` do.

- A word matches when the [analyzer](tuning.md#the-analyzer-of-the-text) of the namespace
  reduces it to a word of the query. So with stemming, `restores` is marked for `restore`.
- fyrr chooses the excerpt with the same rule.
- An excerpt marks at most 100 ranges. One without a match has `[]`.
- Only `output: "excerpt"`, the default, has highlights.

### Matching field

To show the spelling a reader will see in the document, ask for a
`snippet` (needs v0.3.0). For example, search a title with a typo.

```json
{"query":"restroe","query_fuzziness":2,"query_attributes":[{"attribute":"title"}],
 "fields":{"include":["title"],"snippet":true}}
```

A hit whose title is “📦 Restore backups” gets this member.

```json
{"snippet":{"field":"title","text":"📦 Restore backups","ranges":[[2,9]]}}
```

- Each `[start, end)` in `snippet.ranges` counts Unicode codepoints from the
  start of **snippet.text**, even for `field: "searchable_text"`. Slice with
  `text[start:end]` in Python or `Array.from(text).slice(start, end).join("")`
  in TypeScript. Both give `Restore`.
- **Only body offsets** in `excerpt.start`, `excerpt.end` and
  `excerpt.highlights` can go directly into a `fetch` window with the hit's
  `record_id` and `revision`. The excerpt still marks only exact query terms.
- A hit has at most one snippet, from the first matching field in
  `query_attributes` order (default `searchable_text`). For an array,
  `index` is the zero-based position of the matching element.
  The attribute must be among those returned by `fields.include` or
  `fields.exclude`. The body is eligible only when `output` and `text_hits`
  request an excerpt or content for that hit.
- The snippet uses the field's analyzer and the spellings used for ranking.
  It holds up to `excerpt_chars` codepoints (default 1200) and marks up to
  100 whole tokens. A hit found only by vector, or with no complete match
  in an eligible field, has no `snippet`.

## Consistency

By default, a write acknowledged a moment ago may not show yet. Ask for a strong read when
it must:

```json
{"query":"backup","consistency":"strong"}
```

`query`, `fetch`, `aggregate` and `recall` take `consistency`:

| Value | What the answer includes |
| --- | --- |
| `cached` (default) | The version the reader holds, found by its latest [version check](reader-writer.md#reader). |
| `strong` | Every write acknowledged before the request began. The reader checks for a new version first. |

A `strong` request is slower when there is a new version: it waits, within its deadline,
until the reader has switched to it.

- **If the check fails**, the answer is `503 storage_unavailable` with `Retry-After`. fyrr
  never answers from the older version instead. You can safely retry.
- **What it costs.** One `GET` of the [serving head](architecture.md#terms) when nothing
  changed. With an API key, one more `GET` of `api-keys.json`, which requests at the same
  time share. If overlapping reads of the keys disagree, the reader drops both and reads
  once more.

## Retrieval

A search can rank documents in two ways. fyrr calls each a *lane*:

- The **lexical** lane matches words and scores them with BM25.
- The **dense** lane compares vectors: that of the query with those of the documents.

A `query` uses both lanes and fuses their scores. It embeds the text, unless you also send
a `vector`. A `vector` alone uses the dense lane. Set `retrieval` to choose one lane for a
`query` or for all `queries`:

```json
{"query":"restore backup","retrieval":"lexical"}
```

| `retrieval` | Ranks by | Refuses |
| --- | --- | --- |
| Not set | Both lanes, weighted by the namespace's [`dense_weight`](tuning.md#namespaceretrieval) | Nothing |
| `lexical` | Words only. The query is not embedded | `vector`, `vectors`, `vector_attribute`, `exact` (even `false`) |
| `vector` | Vector distance only. Uses your `vector` or `vectors`, or embeds each text | `query_match`, `query_attributes`, `query_fuzziness` (even `0`) |

- Permissions, `filter`, `contains` and `phrase` apply in every case.
- With `vector`, the text still guides the excerpt and the [reranker](#reranking). Send
  `"rerank":{"enabled":false}` to keep the order of the distances.
- A `dense_weight` of zero does not switch a lane off: both still run. Use `retrieval`.
- `retrieval` changes how you read. Stored rows need vectors all the same.

### What the score means

| Search | `score`, before boosts, reranking and fusion of several searches |
| --- | --- |
| Both lanes | Between 0 and 1, fused from both |
| `retrieval: "lexical"` | The BM25 score |
| `retrieval: "vector"`, or a `vector` alone | The negative distance, so that the nearest vector has the highest score |

### When the query cannot be embedded

| Search | What happens |
| --- | --- |
| Both lanes | The lexical lane answers alone, and `metadata.degraded` holds `dense`. With `queries`, the texts that were embedded still use their vectors. |
| `retrieval: "vector"` or `exact: true` | The whole request fails, also when only one of several texts could not be embedded. |

A failed request answers with one of these codes:

| Code | What it means | What to do |
| --- | --- | --- |
| `424 embedding_provider_refused` | The provider refused the request. | Fix the endpoint, model or key in `[embedding]`. |
| `503 storage_unavailable` | The embedding is not available. | Retry. If [`embedding.reader_live`](configuration.md#embedding) is off, the reader never embeds a query: send a `vector` with a single query, or switch it on. |
| `408 deadline_exceeded` | The deadline passed. This can also hit a request that waited for the provider and then found no free execution slot. | Raise `deadline_ms`, or retry when the reader is less busy. |

A search whose caller or filter selects no document needs no embedding.

### How many candidates a search considers

Each lane first fetches its best *candidates*. Fusion, boosts, caps and the reranker work
on these alone, so a document outside them cannot reach the answer.

| Search | Lexical | Dense |
| --- | --- | --- |
| Default | 200 | 75 |
| Both lanes fused with `rrf`, without `boosts` or `caps` | `depth`, at least 50 and at most 200 | `depth`, at least 50 and at most 75 |
| A one-lane sub-query with `fusion` | `depth`, at least 50 and at most 200 | `depth`, at least 50 and at most 75 |

- `depth` is the larger of `limit` and the reranker's `candidates`. For a sub-query, the
  `limit` of that sub-query counts.
- The two smaller windows apply only when every document in the namespace has one record.
  Otherwise the default applies.
- **A larger window can change `rrf` scores**, for documents that enter after rank 50. A
  `limit` above 50, `boosts`, `caps` and a reranker can widen it.

### Executed search path

`"diagnostics":true` shows which lanes ran, how they searched and how many rows they kept.
It works for one `query` or `vector`, and needs an API key with both the `admin` and the
`read` role. An OIDC user, or a key without both roles, gets `403 forbidden`. The key
still sees only the rows it may read.

```json
{"query":"backup","diagnostics":true}
```

Read three places in the answer:

- `metadata.publication_id`: the [published version](architecture.md#terms) that was
  searched.
- `metadata.degraded`: lanes lost to a failure.
- `metadata.telemetry.diagnostics`: the fields below. Only lanes that ran are there, and
  an answer without hits has no diagnostics at all.

| Field | Meaning |
| --- | --- |
| `lexical.candidate_limit`, `dense.candidate_limit` | The most [candidates](#how-many-candidates-a-search-considers) of the lane, before boosts and grouping. |
| `lexical.retained`, `dense.retained` | Rows the lane kept. It can be zero for one lane while the other finds hits. |
| `lexical.filter`, `dense.filter` | [How the lane was limited](#filter-values) to the rows that the caller may read and the request selects. |
| `lexical.direct_page` | `true`: the lane returned the final page itself, already cut to `limit`. |
| `lexical.widened`, `dense.widened` | The lane used a larger window or candidate pool. A filtered vector search can choose the larger pool on its first pass. |
| `dense.route` | `indexed`: through the index, and perhaps a scan of rows not in it yet. `exact_requested`: you sent `exact: true`. `exact_fallback`: fyrr chose an exact scan, for example for a narrow filter or when the index found too few rows. |
| `dense.probes_widened` | The search read more index partitions than `nprobes` in some segment. |
| `dense.probes_cut_short` | The search stopped early at the configured [`probe_widening`](performance.md#reader-search-and-memory) bound. |
| `rerank` | Whether the reranker ran, also when it failed. |

`dense.retained` is at most 75 with both lanes, or 50 to 75 with the smaller `rrf` window. A
vector-only search for up to ten hits can keep only ten rows. The number does not tell how
many rows the search [rescored](performance.md#refinement) to find them.

`telemetry` also counts `lexical_candidates_fetched` and `dense_candidates_fetched`. These
include extra and repeated reads, and a row can count in both lanes. A missing counter
means zero.

Diagnostics never show the filter's text, the times of a provider or whether an embedding
was cached. Their bytes count toward the response budget.

#### Filter values

| Value | How rows were selected |
| --- | --- |
| `row_mask`, `sql`, `sql_and_row_mask` | Before a scan or an index search, by a set of rows, a condition or both |
| `selected_rows` | Only the selected rows were scored |
| `partition_routing` | While the search went through the partitions of the vector index |

## Matching tokens

A *token* is a word as the index stores it. The
[analyzer](tuning.md#the-analyzer-of-the-text) cuts text into tokens. It makes them lower
case and, when configured, reduces them to a stem, so that `restoring` and `restore` are
one token. Your query goes through the same analyzer.

| What must match | Use |
| --- | --- |
| At least one word (default) | Nothing to set |
| One case-sensitive identifier occurrence | [`query_match: "identifier"`](#one-code-identifier) |
| Every word of the query | [`query_match: "all"`](#all-words) |
| Words in a certain attribute | [`contains`](#words-in-an-attribute) |
| Words next to one another | [`phrase`](#a-phrase) |
| An exact code, such as `AB-1234` | [A filter on an attribute](guides/full-text-search.md#6-find-exact-codes). A phrase also finds `ab 1234`. |
| The start of a value, or a part of it | [A text test in `filter`](#a-prefix-or-a-part-of-a-word) |
| Words with typing errors | [`query_fuzziness`](#misspelled-words) |
| Words in a title or another attribute, for the score | [`query_attributes`](#search-other-attributes) |

**Conditions or ranking?** `contains`, `phrase` and `filter` are conditions: every hit
meets them, also one that the vector found. `query_match`, `query_fuzziness` and
`query_attributes` change the lexical lane alone. Next to them, the dense lane can still
return a document that has none of the words. Add `retrieval: "lexical"` to prevent that.

### One code identifier

Needs v0.3.0.

```json
{"query":"load_entry","retrieval":"lexical","query_match":"identifier","limit":1,"text_hits":1,"excerpt_chars":512,"consistency":"strong"}
```

Use this for whole names in code, including references and comments.
The query starts with a letter or underscore, contains letters, numbers or
underscores and has at least one letter or number. The spelling and case
must match. A neighboring Unicode letter, number or underscore disqualifies
an occurrence. The reader treats record edges as boundaries.

Send one `query` with lexical retrieval, relevance order and excerpt output.
The usual consistency and limit defaults apply. The namespace must use the
`simple` tokenizer and the query must yield at least one indexed term.
The excerpt must fit the query in Unicode codepoints and `text_hits` must
be positive. Disable any configured reranker. Boosts, caps,
`query_attributes` and `query_fuzziness` are incompatible.

After permissions and filters, the reader takes candidates as for `all`
on `searchable_text`, without regard to case. It checks up to 64 of them in
BM25 and key order before grouping matching records by document. Both `score`
and the optional `lexical_score` keep the raw BM25 score. Neither the excerpt
size nor the page size changes which record wins.

#### Every use of a name

This asks who uses `load_entry` in all repositories that the caller may read:

```json
{"query":"load_entry","retrieval":"lexical","query_match":"identifier","group_documents":false}
```

`lines` of a hit has every line of the record with the name, in order:

```json
{"hits":[{"project":"acme/shop","title":"src/cart.py","source_uri":"https://github.com/acme/shop/blob/4f1c…/src/cart.py",
  "lines":[{"start":13,"text":"from lib.io import load_entry"},{"start":812,"text":"    entry = load_entry(path)"}]}],
 "identifier":{"complete":false,"next_cursor":"64.0.9c1f…","note":"Matches by name, …"}}
```

- **`start`** counts the Unicode codepoints of the record before `text`. Use it
  with the record ID and revision in a `window` of `fetch`. The line ending (LF
  or CRLF) is not in `text`. Of a line longer than `excerpt_chars` you get a
  part around the first occurrence of the name.
- **`identifier.complete: true`** means that this answer and the pages before it have
  every line with the name in the indexed records that the filters select and the caller
  may read.
- **`identifier.next_cursor`** is there when more records can hold the name. Send it as
  `cursor` with the same arguments, also after an answer without a hit. A page ends
  after 64 checked records, `limit` hits, or the record that brings it to 200 lines.
- **`409 stale_cursor`** answers a cursor of another person, and a cursor after new
  content was published or after an argument (except `deadline_ms`) or the caller's
  rights to the records of earlier pages changed. Records may have moved between the
  pages then, so start again without the cursor. In a namespace that publishes once a
  minute, a long walk of 15 to 20 pages may have to start again: narrow the filter.
- **`complete: false` without `next_cursor`** means that lines are left out which no
  next page has: of a grouped document's other records, of hits after `text_hits`, of
  hits cut by `reader.max_response_bytes`, or of records that no page reached: a
  page can start after at most 999 candidates. Send `group_documents: false`, leave out
  `text_hits`, lower `limit` or narrow the filter.
- **Grouping is per page.** With `group_documents` on, a document can come again on a
  later page with another record.
- **Only the name is compared.** No compiler confirms that a line uses the same
  function. A call through another name, such as `_load` after
  `from lib.io import load_entry as _load`, is not listed, but the import is.
  The list has comments and declarations, too, and never code that is not
  indexed. So no hit does not prove that nobody uses the name.

A page that stopped at 64 checked records, or at scores that the index cannot put
in order, also has `lexical` in `metadata.degraded`. `excerpt` is the first of the
lines that is not cut.

The MCP [`search`](mcp-tools.md#search) tool takes `query_match: "identifier"` with
`query` alone. It is always lexical and never groups.

#### Find a declaration

To find a declaration in indexed GitHub files when you know only its exact
simple name, send this body to
[`POST /v1/namespaces/{namespace}/query`](http-api.md#a-first-write-and-a-first-search).

```json
{"query":"within","retrieval":"lexical","query_match":"identifier","limit":3,"text_hits":3,"excerpt_chars":320}
```

For example, three hits could show these lines.

| End of `source_uri` | `excerpt.text` | What it is |
| --- | --- | --- |
| `prepare/bounds.rs` | `pub(crate) fn within(bound: u64, max: u64, taken: u64) -> u64 {` | Declaration |
| `src/models.ts` | `/** Match any term (default), all terms, or a whole case-sensitive identifier within all-term candidates. */` | Comment |
| `src/prepare.rs` | `assert!(taken + within(bound, 256 * 1024, taken) <= 256 * 1024);` | Call |

The reader does not label the lines. Choose the intended file yourself. Other
files, or other lines of these files, can declare the same name. Set `FILE_URI`
to the exact `source_uri` and use the full build to
[look up the declaration](cli.md#find-a-declaration-in-one-indexed-github-file).

```sh
jq -nc --arg uri "$FILE_URI" '{file_uri:$uri,definition:"within"}' | fyrr context read
```

The search sends the name to the reader over HTTP. This read sends the file
URI and matches the name locally.

### All words

```json
{"query":"restore backup","query_match":"all","retrieval":"lexical"}
```

`any`, the default, finds documents with at least one word of the query. `all` finds only
those with every word. It needs a `query` or `queries`. The excerpt follows the words of
the query.

### Words in an attribute

```json
{"query":"waterproof","contains":[{"attribute":"title","all":"red shoes"}]}
```

`contains` holds 1–16 conditions, and a hit meets all of them. It also works with a
`vector`.

| Member | Meaning |
| --- | --- |
| `attribute` | A `string` attribute or an array of strings. Its [index](tuning.md#namespaceattributes) must have `full_text`. |
| `all` | The value holds every token of this text, 1–4096 UTF-8 bytes. |
| `any` | The value holds at least one token of this text, 1–4096 UTF-8 bytes. |

- Each condition has exactly one of `all` and `any`.
- In an array, one element must match by itself.
- The analyzer of the attribute's index cuts the text.

### A phrase

```json
{"query":"backup","phrase":{"text":"restore a backup"}}
```

A hit holds the tokens of `text` next to one another and in this order. `phrase` also
works with a `vector`, and MCP [`search`](mcp-tools.md#search) takes it too.

| Member | Meaning |
| --- | --- |
| `text` | The phrase, 1–4096 UTF-8 bytes. |
| `slop` | Tokens allowed in between. Only `0`, the default, is accepted. |

- **The namespace needs positions.** Create it with
  [`fts_positions = true`](tuning.md#namespace); otherwise a phrase is `400
  invalid_argument`. They make the index [larger](tuning.md#the-size-of-the-positions).
- **Only the text of the document is searched** (`searchable_text`), never an attribute.
- **A removed stop word stands for any one token.** With English stop words, `alpha the
  beta` finds `alpha the beta` and `alpha gamma beta`. `alpha beta` finds neither. At the
  start of a phrase, a stop word requires nothing.
- **A phrase of only stop words or punctuation** finds nothing. An empty or blank one is
  `400 invalid_argument`.

### A prefix or a part of a word

To test a `string` attribute for a prefix, a substring or a regular expression, use a
[text test](mcp-tools.md#text-tests) in `filter`. It is case-sensitive:

```json
{"query":"waterproof","filter":{"field":"title","op":"starts_with","value":"Red"}}
```

`contains` can also search an attribute whose index has the [`ngram`
tokenizer](tuning.md#analyzer-of-a-full-text-index). Its tokens are short pieces of the
value. `all` then asks for every piece of your text that the index keeps, in any order.
**That is not a substring or prefix match:**

- The index keeps pieces of `ngram_min_length` to `ngram_max_length` characters that are
  shorter than `max_token_length` bytes. With `prefix_only`, it keeps only those at the
  start of the value.
- The rest of your text is ignored. With `prefix_only` and pieces of 3 characters, `red
  shoes` counts only as `red`, so it also finds `red fox`.
- A text of which it keeps no piece finds nothing.

### Misspelled words

```json
{"query":"retreival polcy","query_fuzziness":"auto"}
```

`query_fuzziness` says by how many edits a word of `query` or `queries` may differ from a
word in a document. An edit inserts, deletes or replaces one character. Two swapped
characters are two edits.

| Value | Edits allowed |
| --- | --- |
| `0` (default) | None |
| `1` or `2` | That many. `retreival` finds `retrieval` with `2`, not with `1` |
| `"auto"` | None for a token of up to 2 characters, 1 for up to 5, and 2 for a longer one |

- The length is that of the token, after the analyzer has reduced the word.
- The first character must always be right. A token of more than 24 characters matches
  only exactly.
- At most 32 tokens of a query may take edits. A repeated token counts each time, and so
  does each attribute in `query_attributes`. More are `400 invalid_argument`.
- It is refused with `query_match: "all"` and for an attribute whose index has the `ngram`
  tokenizer. That includes the value `0`.

**What stays exact:** `contains`, `phrase`, `filter`, the excerpt and `excerpt.highlights`. When
only a similar word matched, the excerpt is the start of the text and nothing is marked.
A [snippet](#matching-field) can show the similar word. The reranker gets the query as you sent it.

#### Which similar words are found

- **At most 50 for each token**, besides the token itself. Words one edit away come first,
  then those two edits away, each group in alphabetical order.
- **Words that the caller may not read.** When all 50 words occur only in documents that the
  caller may not read, fyrr takes the next 50 instead. It does this up to three times for a
  token, and checks at most 8 times in a request. The request's own `filter` plays no part.
- **A deleted word can keep a place** while the index still lists it. Deleting the last
  document of an index segment, or rebuilding the index, can remove the word and make room
  for another.
- **A word that the analyzer would change again** takes no place and is not found. With a
  `language`, that is a stem that the stemmer would shorten again. With `ascii_folding` or
  the `unicode` tokenizer, it is a word of a few rare characters, such as `ℂ` or `⑴`.
- **Similar words come from the whole index**, also from documents the caller may not
  read. Only readable documents are returned. But which ones a query finds can reveal that
  a word occurs somewhere in the namespace ([score
  statistics](security.md#score-statistics)).

#### How similar words score

A token scores the sum of the BM25 scores of its own spelling and of its similar words.
Each word is scored by itself, so a rare misspelling in a document can rank above a common
word that is spelled right. A word similar to two tokens counts for both, and a repeated
token counts again.

### Search other attributes

By default, the lexical lane scores the text of the document. `query_attributes` names
what to score instead:

```json
{"query":"waterproof boots",
 "query_attributes":[{"attribute":"title","weight":3},
                     {"attribute":"description"}]}
```

Name 1–8 attributes, each once:

| Member | Meaning |
| --- | --- |
| `attribute` | `searchable_text`, which is the text of the document, or a `string` or string array attribute whose [index](tuning.md#namespaceattributes) has `full_text`. |
| `weight` | How much its score counts, from 0.000001 to 100. Default 1. |

- **Score.** A document gets the sum of its weighted scores. With both lanes, only the ratio
  of the weights counts, because the sum is normalized before the fusion. With `retrieval:
  "lexical"`, larger weights also give a larger `score`.
- **With `query_match: "all"`**, one attribute must hold every word. Half of them in the
  title and half in the description is no match.
- **The excerpt** still comes from the text of the document.

#### Arrays of strings

Name an array alone: next to another attribute it is `400 invalid_argument`. Each element
counts as a text of its own. The array scores by its best element, and `query_match:
"all"` needs every word in one element.

Large arrays, or many equal scores, can hide some matches. When one array fills the list of
[candidates](#how-many-candidates-a-search-considers), the lexical lane reads further, at
most four times in all. It reads up to 4,096 entries for 200 candidates, and 1,024 for 50.
If matches can still be missing, `telemetry.lexical_tie_bound_hits` in `metadata` is above
zero.

## Boosts

`boosts` move documents up by a number or by a date, such as popular or recent ones:

```json
{"query":"restore a backup","limit":10,
 "boosts":[
   {"function":"attribute","attribute":"views","weight":0.2,"midpoint":1000},
   {"function":"recency","attribute":"modified","weight":0.3,"midpoint":"30d",
    "origin":"2026-11-23T09:00:00Z"}]}
```

Send 1–8 boosts. Each adds its `weight` times a value between 0 and 1 to the score:

| `function` | Adds | In words |
| --- | --- | --- |
| `attribute` | `weight × x / (x + midpoint)` for the number `x` | Half the weight at the midpoint, and close to all of it for a large `x`. |
| `recency` | `weight × midpoint / (midpoint + d)` for the distance `d` from `origin` | All of the weight at `origin`, and half of it one midpoint before or after. |

| Member | Meaning |
| --- | --- |
| `attribute` | For `attribute`, an `int`, `uint` or `float` attribute. For `recency`, a `datetime` attribute or `updated_at`. |
| `weight` | A number from 0 to 1000000. |
| `midpoint` | Above 0. For `recency`, a duration such as `12h` or `30d`: a whole number and `ms`, `s`, `m`, `h` or `d`. |
| `origin` | Only for `recency`, and required there: an RFC 3339 time. |

- **Send the current time as `origin`.** The reader does not fill it in.
- **Choosing a weight.** Relevance lies between 0 and 1. A weight of 0.2 moves a document
  up by at most 0.2, and a weight of 1 can outweigh relevance.
- **No value, no boost.** A document without the attribute gets 0, and a negative `x`
  counts as 0.
- **One lane alone.** With a `vector` alone or with `retrieval`, a boost that adds anything
  first normalizes the scores to the range from 0 to 1. `score` is then the sum.

### What a boost can and cannot do

- It reorders the [candidates](#how-many-candidates-a-search-considers), up to 200 from
  the lexical lane and 75 from the dense lane. A candidate can rise to the first place.
  Any other document needs a [filter](#filter-versus-boost).
- It never reads an attribute of a document the caller may not read.
- `source_cap`, the namespace's [soft limit per source](tuning.md#namespaceretrieval),
  still applies afterwards.
- A reranker blends its score with the boosted one. With a reranker weight of 1, the
  reranker alone decides the order.
- Sending `boosts` switches off a [shortcut of the vector search](performance.md#refinement).
  So the search can find other candidates, even with a weight of 0. That weight does not
  change the score of a candidate.

### Filter versus boost

Use a filter when a document must be found. A boost only reorders the
[candidates](#how-many-candidates-a-search-considers), so it cannot help a document that
is not among them. This script shows the difference:

- A long guide matches the text weakly and the vector not at all. It has the highest
  `authority`.
- About 200 short documents match both the word and the vector.

Run it in Bash from the repository root with `fyrr` on `PATH`. The
[guide setup](../examples/guides/start) starts a private local deployment.

```sh
(
  set -euo pipefail
  source examples/guides/start
  trap fyrr_stop EXIT

  write_rows() {
    curl -fsS "$WRITER/v1/namespaces/restore-demo/documents" \
      -H "Authorization: Bearer $WRITE_KEY" -H 'Content-Type: application/json' --data-binary @-
  }
  jq -n '
    def unit($i): [range(1024) | if . == $i then 1 else 0 end];
    {settings:{attributes:{authority:"int"}}, upserts:
      [{id:"guide", text:("restore" + (" notes" * 60)), vector:unit(1), authority:100}] +
      [range(199) | {id:("short-" + tostring), text:"restore", vector:unit(0), authority:0}]}
  ' | write_rows

  search_rows() {
    jq -n --argjson extra "$1" '
      {query:"restore", vector:([1] + [range(1023) | 0]), limit:75,
       output:"metadata", consistency:"strong", diagnostics:true} + $extra' |
    curl -fsS "$READER/v1/namespaces/restore-demo/query" \
      -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' --data-binary @- |
    jq '{first:.hits[0].root_id, guide_rank:([.hits[].root_id] | index("guide") | if . then .+1 else null end),
         publication:.metadata.publication_id, work:.metadata.telemetry}'
  }
  boost='{"boosts":[{"function":"attribute","attribute":"authority","weight":100,"midpoint":1}]}'
  search_rows "$boost"
  jq -n '{upserts:[{id:"short-199", text:"restore", vector:([1]+[range(1023)|0]), authority:0}]}' | write_rows
  search_rows "$boost"
  search_rows '{"filter":{"field":"authority","op":"eq","value":100}}'
)
```

| Search | Result |
| --- | --- |
| Boost, 199 short documents | The guide is lexical candidate 200. The boost puts it first. |
| Boost, 200 short documents | The guide is no candidate in either lane, so the boost cannot help. This holds even though the lexical lane reads 201 rows: only 200 are ranked. |
| Filter, 200 short documents | The filter selects the guide before the lanes choose candidates. It comes first without a boost. |

## Grouping and caps

A long document has several records, and the lanes rank records. By default you get one
hit per document: its best record. Change that with two fields:

```json
{"query":"quarterly report","limit":20,
 "group_documents":false,
 "caps":[{"attribute":"author","max":3}]}
```

| Member | Meaning |
| --- | --- |
| `group_documents` | `false` returns every matching record as a hit of its own. Default `true`. |
| `caps` | 1–4 caps `{"attribute": ..., "max": ...}`: at most `max` hits (1–75) for each value of the attribute. |

**Caps**

- You can cap `author`, `project`, `source_type` and each declared `string` attribute,
  each once. You cannot cap the ID of a document.
- A hit without a value is not capped. With several caps, a hit is dropped when any of its
  values has reached its cap.
- A cap is strict. The next candidate takes the place of a dropped hit. **When the
  [candidates](#how-many-candidates-a-search-considers) run out, the answer is shorter
  than `limit`.**
- fyrr reads the values only for documents the caller may read, so a cap reveals nothing
  about the others.

**Records**

- With `group_documents: false`, `limit` and the namespace's
  [`source_cap`](tuning.md#namespaceretrieval) count records, not documents.
- `source_cap` is soft: it puts the records it skipped after the others. So the answer is
  not strictly best first across sources.

**Order of work:** boosts first, then records and caps, then the reranker. The reranker
reorders hits and never adds one. All of this also holds for the answer from words alone
when the [query cannot be embedded](#when-the-query-cannot-be-embedded).

## Sub-queries

`sub_queries` runs 1 to 16 searches in one request, each with its own filter and limit:

```json
{"sub_queries":[
   {"query":"backup policy","limit":5,
    "filter":{"field":"project","op":"eq","value":"ops"}},
   {"vector":[0.12,-0.40],"limit":3}]}
```

If the searches differ only in their text, `queries` is shorter: see
[`search`](mcp-tools.md#search).

| Member of a sub-query | Meaning |
| --- | --- |
| `query` | The text to search, 1 to 4096 bytes. |
| `vector` | A query vector, used instead of an embedding of `query`. |
| `vectors` | The query vectors of a `multi` `vector_attribute`, instead of `vector`, as for [`search`](mcp-tools.md#search). |
| `vector_attribute` | The [vector attribute](tuning.md#namespacevectors) to search. Default the built-in `vector`. |
| `retrieval` | [One lane](#retrieval) for this search. |
| `filter` | A [filter tree](mcp-tools.md#filters) for this search. |
| `limit` | Required: 1 to 75 hits. |

Each sub-query needs a `query`, a `vector` or `vectors`. A text and a vector together are
fine.

### What the whole request decides

- **Filters.** `filter`, `sources`, `projects` and the other filters of the request apply
  to every sub-query, together with its own.
- **Output.** `output`, `text_hits`, `excerpt_chars`, `fields` and `consistency` apply to
  all. `text_hits` counts for each sub-query, or over the final ranking with `fusion`.
  Here it may be larger than a `limit`.
- **Deadline.** `deadline_ms` covers all sub-queries together.
- **Reranking.** `rerank` applies to all. A sub-query without text is reranked only when
  `rerank.query` gives one.
- **Version.** All sub-queries read the same published version.
- **Refused beside `sub_queries`:** `query`, `queries`, `vector`, `vectors`, `order`,
  `order_by`, `offset`, a request `limit` without `fusion`, and the fields marked in
  [What goes together](#what-goes-together).

### The answer

| | Without `fusion` | With [`fusion`](#fusion-and-reranking) |
| --- | --- | --- |
| Order | The hits of the first sub-query, then those of the second, and so on | One ranking |
| A document found twice | A hit for each sub-query | One hit |
| `query_index` | The sub-query of the hit, counted from 0 | The sub-query that added the most to the score, counted from 0 |
| Number of hits | The sum of all `limit`s, at most the namespace's [`max_documents`](tuning.md#namespaceretrieval) (default 75). A larger sum is `400 invalid_argument` | The request's `limit`, at most `max_documents` |
| `limit` of a sub-query | Its number of hits | How many documents it gives to the ranking |

## Fusion and reranking

`fusion` and `rerank` decide for one request what the settings of the namespace otherwise
decide:

```json
{"queries":["backup policy","restore runbook"],
 "fusion":{"method":"rrf","weights":[2,1]},
 "rerank":{"query":"how do we restore a backup"}}
```

### Fuse several searches

With `queries` or `sub_queries`, `fusion` merges all results into one ranking. Without it,
the hits of `queries` are taken in turns, one from each query.

| Member | Meaning |
| --- | --- |
| `method` | Required: `rrf`, reciprocal rank fusion. |
| `rank_constant` | A positive integer. Default 60. |
| `weights` | One number from 0 to 1,000,000 for each search, in request order. Default 1 each. |

- **Score.** A document gets `weight / (rank_constant + rank)` from every search that
  finds it, and these are added up. `rank` starts at 1 and is counted after the reranker.
- **`query_index`** names the search that added the most to the score, counted from 0.
- **`limit`** is the length of the final ranking. The default is 20. The maximum is 20
  with `queries` and 75 with `sub_queries`. The answer never holds more than the
  namespace's `max_documents`.

### Fuse words and vectors differently

With one `query`, `fusion` replaces the namespace's method of
[combining the two lanes](tuning.md#namespaceretrieval):

```json
{"query":"backup policy","fusion":{"method":"rrf"}}
```

| Member | Meaning |
| --- | --- |
| `method` | Required. `rrf` uses the ranks in each lane, `l2` the size of the scores. |
| `rank_constant` | Only with `rrf`. Default the namespace's `rrf_rank_constant`. |

- `weights` is refused. The namespace's `dense_weight` sets how much each lane counts.
- With `rrf`, a lane scores `(rank_constant + 1) / (rank_constant + rank)`. The score
  stays between 0 and 1, so `boosts` and `caps` work as usual.
- A larger `limit` [can change the scores](#how-many-candidates-a-search-considers) of `rrf`.

### Reranking

A reranker is an outside model that scores the best candidates again. A namespace has one
when [`[namespace.rerank]`](tuning.md#namespacererank) sets it. Its candidate count,
deadline and spend limit always apply.

| Member of `rerank` | Meaning |
| --- | --- |
| `enabled` | `false` makes no reranker call for this request. Default `true`. |
| `attribute` | What to score: a typed `string` attribute, or the namespace's [`text_attribute`](tuning.md#namespacewrite_api) (default `text` in write-API namespaces). Default the text of the record. |
| `query` | The text to score against, for every search of the request. Default the text of each search. |

- A search by `vector` alone is reranked only when you set `query`. This is the only
  member that can cause an extra call.
- Without a configured reranker, a `rerank` that does not set `"enabled":false` is `400
  invalid_argument`.
- When the reranker's configured weight is zero, order and scores are the same as with
  `enabled: false`.

## Aggregate

`POST /v1/namespaces/{namespace}/aggregate` counts documents, or computes a sum, average,
minimum or maximum, for all of them or for each group:

```sh
curl https://fyrr.example.com/v1/namespaces/main/aggregate \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"group_by":["status"],"aggregations":[{"op":"count"},{"op":"avg","field":"price"}]}'
```

It answers `{"groups": [{"key": [...], "values": [...]}], "metadata": {...}}`. `key` holds
the group's value for each `group_by` field. `values` holds the results. Both are in
request order.

| Member | Meaning |
| --- | --- |
| `aggregations` | 1–16 computations `{"op": ..., "field": ...}`. |
| `group_by` | 1–4 fields. Without it, everything is one group, which is there even when it holds no document. |
| `filter` | A [filter](mcp-tools.md#filters) tree, as for `search`. |
| `deadline_ms` | 1–300000; default 10 s. |
| `consistency` | As for [`query`](#consistency). |

| `op` | `field` | Result |
| --- | --- | --- |
| `count` | None | The number of documents |
| `count` | A built-in field or any declared attribute | The number of documents with a value. An empty array is a value, `null` is none |
| `sum`, `avg` | An `int`, `uint` or `float` | The sum or the average |
| `min`, `max` | A field that `group_by` takes | The smallest or the largest value |

`group_by` takes built-in fields and declared attributes with a single value. It refuses
arrays and `bytes`. The built-in fields are `source_id`, `root_id`, `source_type`,
`project`, `author` and `updated_at`. Connector `key=value` labels (the
[`attributes`](mcp-tools.md#fields-and-values) filter field, not typed attributes) cannot
be counted or grouped. The MCP tool [`aggregate`](mcp-tools.md#aggregate) takes the same
arguments except `consistency`.

### How documents are counted

- Only documents that the caller may read and `filter` selects count.
- A document counts once, however many records it has. Its value is that of its first
  record.
- A document without a value in a `group_by` field is in no group.
- `null` values are skipped. A `sum`, `avg`, `min` or `max` over no value is `null`.
- Groups are sorted by `key`: numbers by value, text by its bytes, `datetime` by time.

### Number formats

- A `sum` of whole numbers is exact while it fits 64 bits, signed or unsigned. Beyond that
  it is an approximate float.
- An `avg` and a `sum` of floats are floats. A `sum` of floats that is not finite is
  `null`.
- `-0.0` is returned as `0.0`.
- `datetime` and `uuid` look as in [the attributes of a hit](#attributes-in-a-hit).

### When an aggregate is too large

You never get partial results. The request fails instead:

| Code | What it means | What to do |
| --- | --- | --- |
| `400 scan_limit_exceeded` | More readable rows match than `reader.filter_count_max_rows`. Rows count here, not documents. | Narrow the filter or raise the setting. |
| `400 invalid_argument` | The answer has more than 1000 groups. | Narrow the filter or group by fewer fields. |
| `503 busy` | Memory for [counting documents once](#memory-for-counting-documents-once) or for [results](#memory-for-results) ran out. | Retry when other requests have finished. If it fails alone, narrow the filter. |

[`list_filters`](mcp-tools.md#list_filters) has no filter, so its row limit applies to
everything the caller may read.

### Memory for counting documents once

When documents can have several records, `aggregate` and `list_filters` share
`reader.dedup_max_bytes` (default `128MiB`). The limit covers all namespaces in the reader
process. Where every document has one record, they use none of it.

Two scans at the same time can both answer `busy`, even when each fits alone. Retry them
one after the other. If one fails alone, narrow its filter or raise
`reader.dedup_max_bytes`.

**Raise `reader.memory_max_bytes` with it.** At startup, the reader sets aside the greater
of 128 MiB and `dedup_max_bytes` from that budget. If you only raise `dedup_max_bytes`,
less room remains for switching to a new version. For example, to go from `128MiB` to
`256MiB`, add 128 MiB to `memory_max_bytes`. A `dedup_max_bytes` below 128 MiB frees no
memory: the rest stays reserved for other requests.

### Memory for results

All namespaces in a reader share 256 MiB for `aggregate` results. A result holds its
memory until it is sent or the client disconnects. If one request is too large alone,
narrow the filter or ask for fewer fields or computations. Long strings make a result much
larger than the number of groups suggests.

This limit is separate from `reader.memory_max_bytes` and from `reader.dedup_max_bytes`.
When a namespace runs [more than eight searches at
once](reader-writer.md#searches-beyond-eight), the extra ones can take up to half of it.

## Recall

A vector index is fast because it does not compare every vector, so it can miss some.
`POST /v1/namespaces/{namespace}/recall` measures how many of the nearest rows it finds
([Vector recall](operations.md#vector-recall)):

```sh
curl https://fyrr.example.com/v1/namespaces/main/recall \
  -H "Authorization: Bearer $ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"count":20,"filter":{"field":"status","op":"eq","value":"open"},"deadline_ms":60000}'
```

```json
{"samples": 20, "rows": 41873, "approximate": true,
 "recall_at_10": 0.97, "recall_at_75": 0.94}
```

In this answer, the index found 97% of the 10 nearest rows on average.

**Who may call it:** an API key with both the `admin` and the `read` role. Its `readers`
decide which rows it samples. An OIDC user, or a key without both roles, gets `403
forbidden`, because a filter and `samples` could reveal something about values the caller
may not see. No MCP tool does this.

| Member | Meaning |
| --- | --- |
| `count` | Required: 1–100 stored vectors to measure. fyrr takes the first rows, in storage order, that the key may read and `filter` selects. |
| `filter` | A [filter](mcp-tools.md#filters) tree, as for `search`. Every search of the run uses it. |
| `deadline_ms` | 1–300000; default 10 s. |
| `consistency` | As for [`query`](#consistency). |

For each sampled vector, the reader finds the 75 nearest rows twice: as a query does, and
by an exact scan. Then it compares the two.

| Field of the answer | Meaning |
| --- | --- |
| `samples` | Vectors measured. It is lower than `count` when fewer rows are selected. |
| `rows` | Rows that the key may read and `filter` selects. Each exact scan reads all of them. |
| `approximate` | `false` when at least one sample [did not use the index](#when-approximate-is-false), or when there was no sample. |
| `recall_at_10`, `recall_at_75` | The share found among the 10 and the 75 nearest, averaged over `samples`. `null` without a sample. |

The answer names no document and holds no text or vector.

### Before you trust the number

- **It is a little too high for real queries.** Each sample is the vector of a stored row
  and usually finds itself.
- **It covers the built-in `vector` only**, not a
  [vector attribute](tuning.md#namespacevectors).

### When `approximate` is `false`

At least one sample was searched exactly, so its recall compares two exact answers and
says nothing about the index. This happens when

- the namespace has no vector index,
- the key can read only rows that are not in the index yet,
- `filter` selects few rows, or
- a reader that is warmed up scans the rows of a
  [key that may read few](performance.md#callers-who-read-few-rows).

### Cost and errors

The run holds one query slot, and every sample scans all selected rows. A large `count` on
a large namespace needs a long `deadline_ms`.

| Code | What it means | What to do |
| --- | --- | --- |
| `408 deadline_exceeded` | The deadline passed. There is no partial answer. | Lower `count`, narrow `filter` or raise `deadline_ms`. |
| `503 authorization_unavailable` | The rights of the key changed during the run. | Run it again. |

The other errors are those of [`query`](http-api.md#errors).
