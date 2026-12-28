# Namespace settings

> **In short**
>
> - Most deployments set only `namespace.name` and the
>   [language](#the-analyzer-of-the-text) of their texts.
> - These settings are **fixed when the namespace is created**. Choose the language,
>   accent handling, vectors and vector index before you create it.
> - You can add attributes and change their indexes later, with a
>   [write request](http-write.md#changing-the-schema). For any other change,
>   [create a new namespace](upgrades.md#switch-to-a-fresh-namespace).
> - To make searches faster, or a reader smaller, see
>   [Search performance and memory](performance.md).

## Find what you need

| You want to | Read |
| --- | --- |
| Know what you can change later | [What is fixed](#what-is-fixed) |
| Search text in German, Japanese or another language | [The analyzer of the text](#the-analyzer-of-the-text) |
| Search for exact phrases | [The size of the positions](#the-size-of-the-positions) |
| Filter and sort by your own fields | [`[namespace.attributes]`](#namespaceattributes) |
| Make filters or text matches on a field fast | [`[namespace.attribute_indexes]`](#namespaceattribute_indexes) |
| Search images, titles or token vectors | [`[namespace.vectors]`](#namespacevectors) |
| Write documents over HTTP | [`[namespace.write_api]`](#namespacewrite_api) |
| Balance text search against vector search | [`[namespace.retrieval]`](#namespaceretrieval) |
| Reorder results with a hosted model | [`[namespace.rerank]`](#namespacererank) |
| Fix slow, imprecise or memory-hungry searches | [Search performance and memory](performance.md) |

Other settings are on other pages: secrets, `[storage]`, `[embedding]` and `[[sources]]`
in [configuration](configuration.md), `[identity]` in [identity](identity.md), and
`[reader]` and `[writer]` in [reader and writer settings](reader-writer.md).

## What is fixed

`fyrr writer namespace create`, or the first write over HTTP, records the settings in the
namespace. From then on, every process uses the recorded settings, whatever its own file
says. **`fyrr writer status` and `fyrr writer commit` warn when the file sets another
value.** They name each such setting on stderr and in `fixed_settings_differ` of their
output. Other commands do not. `fyrr writer namespace create` and a write that sends other
`settings` fail with `namespace_settings_fixed`. One exception: a namespace with a reranker
needs [`[namespace.rerank]`](#namespacererank) in every file.

| Setting | After the namespace is created |
| --- | --- |
| `model`, `dimensions`, `send_dimensions` and `roles` of [`[embedding]`](configuration.md#embedding) | Fixed |
| Analyzer, `fts_positions`, vectors, vector index, retrieval, `write_api` | Fixed |
| `model`, `candidates`, `weight` and `text_chars` of the reranker, and whether there is one | Fixed |
| A declared attribute | Its type never changes and it is never removed |
| New attributes, and the indexes of attributes | Change them with a [write request](http-write.md#changing-the-schema) |
| The other keys of `[embedding]` and of the reranker | Change them in the file of each process, then restart it |
| Everything under `[reader]` and `[writer]` | Change it in the file of each reader or writer, then restart it |

To change a fixed setting, [switch to a fresh
namespace](upgrades.md#switch-to-a-fresh-namespace): create it under a new name, sync its
sources again and move the readers. Documents that came through the write API must be
written again by their clients.

## `[namespace]`

```toml
[namespace]
name = "main"

[namespace.analyzer]
language = "english"
```

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | required | The name of the namespace: lowercase letters, digits and `-`, at most 63 bytes. It starts with a letter or a digit. |
| `fts_positions` | `false` | Lets a search ask for a [`phrase`](http-search.md#matching-tokens). It makes the text index [larger](#the-size-of-the-positions). |
| `analyzer` | `{ tokenizer = "simple", ascii_folding = false, max_token_length = 40, ngram_min_length = 3, ngram_max_length = 3, prefix_only = false }` | How the [text of a document](#the-analyzer-of-the-text) is cut into terms. Set `tokenizer`, `language`, `stop_words`, `ascii_folding` and `max_token_length`, but leave `ngram_min_length`, `ngram_max_length` and `prefix_only` at their defaults. |
| `retrieval` | see below | How text and vector results are combined, and how many come back. See [`[namespace.retrieval]`](#namespaceretrieval). |
| `rerank` | absent | An optional hosted reranker. Without it the reader makes no reranker calls. See [`[namespace.rerank]`](#namespacererank). |
| `attributes` | `{}` | Your own typed fields: name to type. See [`[namespace.attributes]`](#namespaceattributes). |
| `attribute_indexes` | `{}` | The filter and text indexes of attributes. See [`[namespace.attribute_indexes]`](#namespaceattribute_indexes). |
| `vectors` | `{}` | More vectors per document besides the built-in `vector`. See [`[namespace.vectors]`](#namespacevectors). |
| `write_api` | absent | Serves the [document write API](http-write.md). See [`[namespace.write_api]`](#namespacewrite_api). |

The four keys of the vector index are under
[`[namespace]` vector index](#namespace-vector-index).

### The analyzer of the text

```toml
[namespace.analyzer]
language = "german"
```

Choose a [language](#languages) to match word forms. With the German setting above,
`haus` finds `Häuser`. Leave `language` out for mixed texts. fyrr has no stemming for
Czech, Polish or Slovak. Search for the form in the text, for example `mlčenlivosti`
instead of `mlčenlivost`.

Set `ascii_folding = true` to let `reklamacni rad` find `reklamační řád`. The quickstart,
local cache, team server and Helm chart turn it on for new namespaces. So does
`fyrr mcp FOLDER` (needs v0.3.0).

Folding also makes different words match, such as Czech `být` and `byt`, German
`schon` and `schön`, or Swedish `får` and `far`. If those differences matter, set
`ascii_folding = false` before you create the namespace.

The same examples and new folder indexes set `max_token_length = 128` to find full
commit hashes and other long identifiers. Existing indexes keep their limit.

If you reuse a Compose volume with a newer example, keep the original settings.
If you omitted `ascii_folding` or `max_token_length` when you created the namespace,
omit that setting again before restarting. Otherwise
[namespace creation](#what-is-fixed) fails with `namespace_settings_fixed`.

- **Default:** the `simple` tokenizer, lowercase, tokens under 40 bytes, no stemming, no
  stop words and no folding of accents.
- **Keys:** the same keys, defaults and limits as the
  [analyzer of a full-text index](#analyzer-of-a-full-text-index), which also lists the 18
  languages.
- **One exception:** the `ngram` tokenizer and its three keys are a configuration error
  here. Use them on an [attribute](#namespaceattribute_indexes).
- **Fixed:** unlike the analyzer of an attribute, this one never changes.

The analyzer applies to everything that reads the text of a document (`searchable_text`):
text search, `phrase`, the choice of the excerpt and its `highlights`. Attributes with a
full-text index inherit it unless they set their own.

#### Excerpts and highlights

The excerpt is the passage with the most distinct terms of the query. The analyzer decides
what a term is, so two cases can surprise you:

- **Dropped or cut words.** A word of `max_token_length` bytes or more is not a term, in
  the index or in the query. The `simple` tokenizer cuts `error_code` into two terms,
  `error` and `code`.
- **A term at the edge of the excerpt.** When the excerpt ends in the middle of a term, the
  term is not marked. With the `whitespace` tokenizer, an excerpt that ends at the `-` of
  `cat-dog`, or at a no-break space (U+00A0) after `cat`, marks no `cat`.

#### Replaced keys

`fts_stem`, `fts_remove_stop_words`, `fts_ascii_folding` and `fts_max_token_length` are
refused. Use `language`, `stop_words`, `ascii_folding` and `max_token_length` of the
analyzer.

### The size of the positions

Set `fts_positions = true` only for a namespace that needs phrase queries. A namespace
without positions answers a [`phrase`](http-search.md#matching-tokens) with
`400 invalid_argument`, and you cannot add them later.

Positions make the text index larger, in step with the number of words in your documents. By
how much is not measured. To measure it, run this from the checkout:

```sh
scripts/bench-fts-positions --binary target/release/fyrr
```

The script downloads 5,183 abstracts (`BeIR/scifact` from Hugging Face), builds their text
index without and with positions on local storage, and prints the growth.

### `[namespace.attributes]`

```toml
[namespace.attributes]
created = "datetime"
priority = "int"
groups = { array = "string" }
```

Attributes are your own typed fields. You can use them in the
[`filter`](mcp-tools.md#filters) and `order_by` of a search. A namespace has at most 128.

- **Who fills them:** the [document write API](http-write.md). A row without
  a value has `null`.
- **Connector documents leave them empty**, except the
  [five attributes of connectors](#attributes-of-connector-namespaces). A comparison such as
  `priority >= 3` finds none of those documents. To match the `key=value` labels of
  [connector documents](connectors/authoring.md#documents), use the `attributes` argument
  of a [search](mcp-tools.md#filters).
- **Names:** a lowercase letter, then lowercase letters, digits and `_`, at most 128 bytes.
  The names of built-in columns and names that start with `_` are refused. A namespace of
  the write API cannot use `id`, which is the key of a row.
- **Later changes:** you can only [add attributes](http-write.md#changing-the-schema).

### Attribute types

| Type | Values | Default index |
| --- | --- | --- |
| `string` | Text of at most 4096 bytes | B-tree |
| `int` | 64-bit signed integer | B-tree |
| `uint` | 64-bit unsigned integer | B-tree |
| `float` | 64-bit float | B-tree |
| `bool` | `true` or `false` | Bitmap |
| `datetime` | RFC 3339 string, kept in UTC microseconds. The year in UTC is 0000–9999, and leap seconds are refused. | B-tree |
| `uuid` | 8-4-4-4-12 hexadecimal digits, in either case. Stored in 16 bytes. | B-tree |
| `bytes` | Base64 of at most 4096 characters | None: you cannot filter or sort by it |
| `{ array = "<type>" }` | JSON array of values of any type but `bytes`, none of them `null` | Label list |

When a value or a schema does not fit, the write API names the reason:

| Code | What it means | What to do |
| --- | --- | --- |
| `attribute_type_mismatch` | The value has another type than the attribute | Send the declared type |
| `attribute_value_invalid` | The type is right, but the value is not valid for it | Correct the value |
| `attribute_value_too_large` | A `string`, a `datetime` or the Base64 of `bytes` over 4096 bytes, also inside an array | Shorten it, or put it into the text of the document |
| `attribute_limit_exceeded` | This would be the 129th attribute | Use fewer attributes |
| `attribute_name_invalid`, `attribute_name_reserved` | The name breaks a rule above | Choose another name |
| `settings_invalid` | For example, `id` is used as an attribute or as `text_attribute` | Correct the settings. `fyrr writer namespace create` reports the same code |

### Attributes of connector namespaces

A namespace for connectors declares five attributes itself, from the metadata of the
documents:

| Name | Type |
| --- | --- |
| `title`, `team`, `status` | `string` |
| `labels` | Array of `string` |
| `created_at` | `datetime` |

- They count toward the 128, and you filter and sort by them like by any other.
- Your file cannot declare them with another type.
- `title` also has a full-text index, so that a search can rank by it with
  [`query_attributes`](http-search.md#matching-tokens). An entry for `title` in
  `[namespace.attribute_indexes]` replaces that default.
- They are not repeated in the `key=value` labels of a document.
- A namespace created with only the write API omits them by default.

An older release may have created a connector namespace without these five. It is refused:
[switch to a fresh namespace](upgrades.md#switch-to-a-fresh-namespace).

### Inferred attributes

With the write API you do not have to declare every attribute first. When an upsert or a
patch carries an unknown attribute, the writer adds it with the type of its first value.
It looks through the upserts first, then the patches, and skips `null` and empty arrays.

| First value | Result |
| --- | --- |
| A string, an integer, a float, a boolean | `string`, `int`, `float` or `bool` |
| An array | An array of the type of its first element |
| A date, a UUID or Base64 | `string`. Declare `datetime`, `uuid` and `bytes` yourself |
| An integer outside the signed 64-bit range | `attribute_value_invalid`, and nothing is declared. Declare `uint` yourself |
| Only `null` or empty arrays in the whole request | `400 attribute_undeclared` |

Two kinds of requests never infer an attribute and answer `400 attribute_undeclared`:
`patch_where.set`, and a write to a namespace that has no publication yet.

**What you get.** Documents written earlier have `null` for the new attribute. It has the
default index of its type, which the next maintenance builds. The limits on names, values
and the number of attributes apply as for declared ones. Filters, `order_by` and
[`fields.include`](http-search.md#returned-fields) accept the attribute only once it is
declared.

**The first type stays.** A later value of another type is refused with
`attribute_type_mismatch`, also within the same request. For example, `1` declares an `int`,
which refuses `1.5`. A `float` accepts both, so declare it yourself if you need it.

**When a write fails.** The writer checks the rows before it declares anything, so a
request that fails these checks leaves no attribute behind. A write that fails later leaves
the attribute declared and empty. Examples are `409 rejected`, or `503` when the embedding
provider is down. `503 busy` can also mean that another writer added attributes at the same
moment. No row was written, so send the request again.

### `[namespace.attribute_indexes]`

```toml
[namespace.attribute_indexes.status]
index = "bitmap"

[namespace.attribute_indexes.note]
index = false
ngram = true
```

Every attribute except `bytes` has the default index of its [type](#attribute-types). Add
an entry here to choose another one, to drop it, or to add a text index. The name must be
that of a declared attribute.

### Index options

| Option | Default | Works on | Use it for |
| --- | --- | --- | --- |
| `index` | `true` | Every type but `bytes` | Filters and sorting. `true` is the default index of the type and `false` is none. |
| `index = "bitmap"` | | `string` | A field with a few repeated values, such as a status. |
| `index = "btree"` | | `string` | A field with many distinct values, such as an external reference. |
| `full_text` | `false` | `string`, array of `string` | [`query_attributes`](http-search.md#matching-tokens) and the `contains` conditions of a query. |
| `ngram` | `false` | `string` | The filter operators `contains` and `matches` ([text tests](mcp-tools.md#text-tests)). |
| `analyzer` | the namespace's | Types that can have `full_text` | [How the full-text index cuts the text](#analyzer-of-a-full-text-index). |

- A bitmap over many distinct values can take more space and slow down range filters.
- A `string` can have `full_text` and `ngram` together.
- `full_text` on an array indexes each element on its own, so a match never spans two
  elements.
- An option that the type cannot have makes the schema invalid (`settings_invalid` over
  HTTP).

**Without an index** you can still filter and sort: the reader scans the column. That is
cheap in a small namespace. In a large one it takes the time of reading the whole column,
bounded by the request deadline (`deadline_ms`, 10 s by default). Use `index = false` for
attributes that you rarely filter by.

**What an index costs.** The writer builds it and updates it with every publication. Each
index, also the default one, adds one or two storage requests when a reader opens the
namespace. Attributes without values cost less, because identical small files share a
download: 64 declared but unset attributes of a one-document namespace add at most 16
downloads to a cold open.

**Changing indexes later.** The first publication builds every index that the schema asks
for. After that, send a [schema request](http-write.md#changing-the-schema): `true`
returns to the default index, and `false` drops it. Your choice survives growth and
compaction. The next maintenance builds what is missing. The old index serves until the
new one is published, even when a build fails. A build makes writes wait for a
[maintenance step](operations.md#maintenance-and-waiting-writes).

### Analyzer of a full-text index

```toml
[namespace.attribute_indexes.title]
full_text = true

[namespace.attribute_indexes.title.analyzer]
language = "german"
ascii_folding = true
```

An analyzer cuts a text into terms. A full-text index uses the
[analyzer of the namespace](#the-analyzer-of-the-text) unless you give it one here. Every
key is optional. A key that you leave out has the default below, **not the namespace's
value**. Text is always lowercased.

| Key | Default | Meaning |
| --- | --- | --- |
| `tokenizer` | `simple` | `simple`, `whitespace`, `unicode` or `ngram`. See [choose a tokenizer](#choose-a-tokenizer). |
| `language` | absent | Matches word forms (stemming) and removes the stop words of one of the [languages](#languages). |
| `stop_words` | absent | A list of at most 1024 words of 1–64 bytes that replaces the stop words of the language. |
| `ascii_folding` | `false` | Turns accented letters into ASCII, `é` into `e`. |
| `max_token_length` | `40` | 1–1024: a token of that many UTF-8 bytes or more is dropped. The default keeps tokens of up to 39. |
| `ngram_min_length` | `3` | 1–16: the shortest n-gram. |
| `ngram_max_length` | `3` | `ngram_min_length`–16: the longest n-gram. |
| `prefix_only` | `false` | Keeps only the n-grams that start the value. See [`contains`](http-search.md#matching-tokens). |

The last three keys work only with `tokenizer = "ngram"`. They do not apply to the filter
index `ngram = true` above.

#### Choose a tokenizer

| Tokenizer | A token is | Choose it for |
| --- | --- | --- |
| `simple` | A run of letters and digits | Most languages with spaces between words |
| `whitespace` | A run of characters without ASCII white space (space, tab, line feed, form feed, carriage return) | Text whose punctuation belongs to the words |
| `unicode` | A word by the rules of Unicode | Chinese and Japanese, whose words it finds with a dictionary |
| `ngram` | Every substring of the value, spaces included | Matching parts of words |

- With `simple`, a whole run of Chinese, Japanese or Korean characters is one token.
- With `whitespace`, a no-break space does not separate tokens.
- `unicode` cuts a word that its dictionary does not know into parts that it knows. There
  is no other dictionary tokenizer for Chinese, Japanese or Korean.
- `ngram` accepts no `language` and no `stop_words`. Its index holds up to
  `ngram_max_length - ngram_min_length + 1` terms per character of the value, so it is
  several times the size of a word index. `max_token_length` applies to an n-gram too.

#### Languages

The languages are `arabic`, `danish`, `dutch`, `english`, `finnish`, `french`,
`german`, `greek`, `hungarian`, `italian`, `norwegian`, `portuguese`,
`romanian`, `russian`, `spanish`, `swedish`, `tamil` and `turkish`.

- Without a `language` there is no stemming, and only your own `stop_words` are removed.
- With a `language` and `stop_words = []`, words are stemmed and none are removed.
- A stop word is compared with a term after the term is lowercased and stemmed.
- With `unicode` and a `language` but no `stop_words`, fyrr removes the stop words of
  **every** language it knows. Set `stop_words` to remove exactly the words you want.

#### Change the analyzer of an attribute

Send a [schema request](http-write.md#changing-the-schema). It is published at once, but the
index keeps its old terms until the next maintenance has built it again. `fyrr writer serve`
starts that maintenance itself. Otherwise, run `fyrr writer maintain`. The build reads every
row of the attribute, so it takes as long as building the index of a namespace that size.

You can set an analyzer while `full_text = false`. It is kept, and used once you switch
`full_text` on.

### `[namespace]` vector index

```toml
[namespace]
dense_metric = "dot"
dense_element = "f32"
```

These four keys apply to the built-in `vector` and to every [named
vector](#namespacevectors). They are [fixed](#what-is-fixed) when the namespace is created.

| Key | Default | Meaning |
| --- | --- | --- |
| `dense_metric` | `cosine` | `cosine`, `squared_l2` or `dot`: the distance to rank by. Use the one your embedding model was trained for. |
| `dense_element` | `f16` | `f16` or `f32`: how a vector is stored. `f16` takes half the space and rounds each number to 16 bits. |
| `dense_rq_bits` | `1` | 1–9: bits per dimension in the index. More bits give better estimates and a larger index. |
| `dense_partition_rows` | `550` | 32–4096: target rows per partition. See [the size of partitions](#the-size-of-partitions). |

**`dense_metric`:** `cosine` ignores the length of a vector. `squared_l2` is the squared
Euclidean distance. `dot` is the dot product: of two vectors that point the same way as the
query, the longer one ranks higher. The
[namespace report](http-api.md#namespace-report) shows the metric.

**`dense_rq_bits`:** one bit says little about vectors of few dimensions. Below 128
dimensions, try `4` and measure the [recall](http-search.md#recall).

#### Which vectors are accepted

A vector that breaks one of these rules is `400 vector_invalid`. Vectors from an embedding
provider are checked in the same way.

- Every number is finite, and the vector is not all zeros.
- No number exceeds 1e6 in magnitude.
- The vector is not too close to zero: the squares of its numbers add up to at least about
  1.2e-38. A single 1e-20 among zeros is refused.
- With `f16`, the vector must still be finite and not zero after rounding. A number of
  magnitude 65520 or more is refused. `f32` accepts it.

8-bit integer and 64-bit float vectors are not offered.

#### The size of partitions

The vector index groups similar vectors into
[partitions](performance.md#how-a-vector-search-works), and a search looks into the nearest
ones. A smaller `dense_partition_rows` reads fewer rows per partition. It also gives more
partitions to choose from and a costlier build. A larger value does the opposite.

**While the namespace grows,** maintenance adds partitions. When the vectors ask for twice
as many as the index has, one step trains a larger model on a sample of 64 vectors per
partition. Later steps move the older parts of the index to it, and the index serves all the
while. The steps are sized to fit
[`step_max_duration`](reader-writer.md#what-a-maintenance-step-does), but training that has
started runs to its end. Only rows that hold a vector count.

**There is a limit.** The number of partitions stops where training no longer fits half a
step. Beyond that, each partition holds more rows than the target. With the defaults:

| Dimensions | Most partitions | More than twice the target above |
| --- | --- | --- |
| 128 | 4,096, reached at about 2,250,000 vectors | 4,500,000 vectors |
| 1,024 | About 1,720 | About 1,900,000 vectors |

4,096 is the ceiling of Lance. Near the limit, the index grows only for at least a quarter
more partitions, since every row is encoded again.

### `[namespace.vectors]`

```toml
[namespace.vectors.image]
dimensions = 512

[namespace.vectors.title_vec]
dimensions = 1024
from = "title"

[namespace.vectors.tokens]
dimensions = 128
multi = true
```

Every namespace has the built-in `vector`: the embedding of a document's text, or the
vector that a row carries. A namespace of the [document write API](http-write.md) can
declare up to 16 more, for example for an image or a title
([`MAX_VECTOR_ATTRIBUTES`](limits.md)). They are [fixed](#what-is-fixed) when the
namespace is created.

- **`dimensions`** (required): a multiple of 8, 8 to 8192.
- **`from`** (optional): a declared `string` attribute. When a row has no vector of its own,
  the writer embeds the value of that attribute with the `[embedding]` model. `dimensions`
  must be those of the model.
- **`multi`** (default `false`): the row holds a [list of vectors](#lists-of-vectors).

The name follows the rules of an [attribute name](#namespaceattributes). It cannot be `id`,
and no attribute, built-in column or `text_attribute` may have the same name. The keys of
the [vector index](#namespace-vector-index) apply to every vector of the namespace.

#### Search a named vector

Name it in [`vector_attribute`](mcp-tools.md#search). Without that argument, a search uses
the built-in `vector`.

- The caller's permissions and filters apply as in every search.
- A row whose vector is null is not found. That is a row without a vector and without a
  value to embed.
- A named vector is searched but not returned. The [recall](http-search.md#recall) report
  covers only the built-in vector.
- A search with a filter or a text query scans the selected rows instead of using the
  index. So does a search for which the index returns too few rows. The cost grows with the
  number of these rows.
- With a text query, the text search too finds only rows that have this vector.
- The index is built by the commit that brings the first vector.

#### What each vector costs

Each vector has a column and an index of its own, built and updated with every
publication. A reader opens an index at the first search that needs it. That takes at most
2 storage requests, so at most 32 for all 16.

**Large vectors and maintenance.** Maintenance must encode the vectors of one data file
(fragment) in one step of
[`step_max_duration`](reader-writer.md#writermaintenance-writerserve). A write request can
bring 50,000 rows in one file. With the default, a step fits about 63,700 vectors of 1,024
dimensions, or 22,500 of 8,192. A step that also trains the index has half of that, so it can
exceed `step_max_duration` already at 1,024 dimensions.

A step that takes too long is ended, unless its publication is already under way. That writer
process then skips the index for the rest of the run and until the next content publication.
If this happens, raise `step_max_duration`.

#### Lists of vectors

Use `multi = true` for a model that gives one vector per token (late interaction).

- **Write** a list of vectors: `"tokens": [[...], [...]]`. `null` or an empty list leaves
  the row without one. A plain list of numbers, or a vector of other dimensions, is
  `400 vector_invalid`.
- **Search** with [`vectors`](mcp-tools.md#search) instead of `vector`: 1 to 32 vectors of
  the same dimensions. The score of a row is the sum, over the query vectors, of the best
  cosine similarity to any vector of the row.
- **Only with `dense_metric = "cosine"`.** Another metric is refused:
  `vector_attribute_metric_invalid` in the configuration, `400 settings_invalid` from the
  write API.
- **Never with `from`:** the embedding model turns one text into one vector.

A returned score is exact. The index can still miss a row whose compressed vectors
underestimate it. `exact: true` scans every selected row instead. Above 100,000 selected rows
it fails with `invalid_argument`, so narrow the filter. A namespace with too few vectors
to train an index (a few hundred) is always scanned.

A query reads every vector of each row it [rescores](performance.md#refinement), at 2 bytes per
dimension, or 4 with `dense_element = "f32"`. Its cost grows with the vectors per row.
[Lists of vectors in memory](performance.md#lists-of-vectors-in-memory) says what it reserves.

### `[namespace.write_api]`

```toml
[namespace.write_api]
text_attribute = "text"
open = false
```

Enable the [document write API](http-write.md) when you create the namespace.
The writer also needs `[writer.serve.admin]` and the committer. A namespace created
without `[namespace.write_api]` refuses HTTP writes.

To search both inputs together (needs v0.3.0), include `[[sources]]` in the same file.
This adds the [five connector attributes](#attributes-of-connector-namespaces).
Use the same `[[sources]]` blocks on every writer serving this namespace so API
writes preserve synchronized connector grants.
An existing API namespace needs all five with the listed types before it can sync
a connector. Choose a different name for `text_attribute` from any of the five.
Private notes require a separate namespace without connectors.

| Key | Default | Meaning |
| --- | --- | --- |
| `text_attribute` | `"text"` | The key of a row that holds its text. Not one of `attributes`, and not `id`. |
| `open` | `false` | Who may read API documents. `true` shows them to everybody who may search the namespace. |

**`text_attribute`:** the text is indexed for text search and returned as the content of
the document. It is embedded when the row carries no `vector`. New namespaces
reserve `sections` for [multi-record documents](http-write.md#sections-needs-v030)
(needs v0.3.0).

**`open = false`:** a row is readable by the [reader tokens](architecture.md#terms) that it
names. A row that names none is readable by nobody.

**`open = true`:** everybody who may search the namespace reads every API document.
Connector permissions still apply to each document and section.
[`public_read`](reader-writer.md#public-queries) requires an API-only publication. A write that names `readers` is refused with `400 readers_not_enforced`.

Both keys are [fixed](#what-is-fixed) when the namespace is created.



### `[namespace.retrieval]`

```toml
[namespace.retrieval]
dense_weight = 0.7   # more weight for meaning, less for exact words
```

A hybrid query runs a text search and a vector search and combines ("fuses") the two lists.
These keys set the balance and the size of the answer.

| Key | Default | Meaning |
| --- | --- | --- |
| `dense_weight` | `0.5` | 0–1: the weight of the vector search. The text search gets the rest. |
| `fusion` | `"l2"` | `"l2"` combines scores and `"rrf"` combines ranks. A single HTTP query can choose with `fusion`. |
| `rrf_rank_constant` | `60` | At least 1: the constant `k` of `"rrf"`. |
| `source_cap` | `2` | 0–75: soft cap of documents per source, `0` disables it. With [`group_documents: false`](http-search.md#grouping-and-caps) it counts records. |
| `max_documents` | `75` | 1–320: the most unique documents in the answer to several queries. |

The vector search gives up to 75 candidates and the text search up to 200. The answer holds
as many as `limit` asks for, at most 75.

#### Which weight to choose

The weight is fixed when the namespace is created, so choose it before the first sync.

| Language of the questions | `dense_weight` |
| --- | --- |
| The same as in the documents | `0.5`, the default. The text search finds documents that a small embedding model misses. |
| Often another one | `0.8`. The words of the question do not match there, and a common one can outrank the translated passage. |
| Both | `0.6` |

[Issue #2011](https://github.com/fyrr-ai/fyrr/issues/2011) has the measurements.

#### How the scores are combined

**With `"l2"`,** the size of a score counts. A match that stands out, such as a rare
identifier, keeps a high score. A word that matches many documents equally well gets less
credit.

1. The reader takes the text scores (BM25) and, for each vector result, how much closer it
   is than the last one.
2. It divides each list by its L2 norm, and both by their shared maximum. Relevance is
   then in the range 0–1 before boosts.
3. It adds the two with their weights.



This needs hits from both searches, both weights above 0 and all 75 vector candidates.
Otherwise the reader standardizes the scores of each list and applies the logistic
function.

**With `"rrf"`** (reciprocal rank fusion), only the rank counts. In each list, a result gets
`(rrf_rank_constant + 1) / (rrf_rank_constant + rank)`. With the default of 60, that is 1 for
rank 1, 0.98 for rank 2 and 0.87 for rank 10. The value of the vector list counts
`dense_weight` times, that of the text list `1 - dense_weight` times, and the two are added.
Relevance benchmarks typically score lower than with `"l2"` when one search has a much
sharper best hit.

`"rrf"` can be cheaper. In a namespace with one record per document, a query for ten hits
fetches 50 candidates from each search, not 75 and 200. A `limit` above 50, `boosts`,
`caps` or a reranker can raise the number and change the order of the results: [how many
candidates a search considers](http-search.md#how-many-candidates-a-search-considers).

A query by vector alone is not fused.

### `[namespace.rerank]`

```toml
[namespace.rerank]
endpoint = "https://reranker.example.com/v1/rerank"
model = "rerank-model"
api_key = { env = "FYRR_RERANK_API_KEY" }
candidates = 25
weight = 0.5
deadline = "2s"
spend_limit_microusd = 5000000
max_call_cost_microusd = 2000
```

A reranker is a hosted model that reads the query and the best documents and orders them
again. The caller's permissions are applied before anything is sent, but **the text of the
candidates leaves your deployment** for this [provider](architecture.md#terms).

| Key | Default | Meaning |
| --- | --- | --- |
| `endpoint` | required | The HTTPS address of the reranker, at most 2048 bytes, without credentials, query or fragment. Plain HTTP is allowed on loopback only. |
| `model` | required | The model name sent to the provider, at most 256 bytes and not blank. |
| `api_key` | absent | `{ env = "VAR" }`. |
| `candidates` | required | 1–75: how many fused documents to rerank, before `limit` applies. |
| `weight` | required | 0–1: `1` uses the order of the reranker, `0` the fused order. At `0` the reader makes no call and reserves no spend. |
| `deadline` | required | One deadline for every provider call of a search (1ms–300s). |
| `spend_limit_microusd` | required | In millionths of a US dollar. The reader makes no more calls for this namespace once the whole process, over all its namespaces, has spent this much on reranking. |
| `max_call_cost_microusd` | required | At least 1: the most that one call can cost. You vouch for this value. |
| `text_chars` | absent | 200–32768: send only the passage with the most distinct query terms. Without it the whole record is sent. |

- **Spend:** the reader reserves `max_call_cost_microusd` before each call and never gives
  it back, even when the call fails. The limit holds for the life of the process.
- **Calls:** a search makes up to four calls at once. The deadline covers preparation and
  all calls. The reader never retries and never follows redirects.
- **Concurrency:** a search that waits for the provider lets another search run meanwhile.

**Every process needs the table.** The namespace records only `model`, `candidates`,
`weight` and `text_chars`. The other keys come from the file of each process that serves or
writes the namespace. Without `[namespace.rerank]`, a reader refuses such a namespace:

| Where | What you see |
| --- | --- |
| `fyrr reader check`, or the start of a reader | `incompatible_index` |
| A running HTTP reader, for a namespace named in the request path | `503 authorization_unavailable` with `Retry-After: 1`, also when you repeat the request |

Add the table to the reader's file and restart it.
