# Namespace and search tuning

> **In short**
>
> - `[namespace]` names the deployment (`name` is the one required key) and
>   holds the full-text, retrieval and reranker settings.
> - Every key but `name` is the default for a namespace created from this
>   file. `writer namespace create` records them in the namespace, which keeps
>   them for its life: a process with another file serves it with the
>   namespace's own settings. To change one, create a new namespace; only the
>   attributes and their indexes can change, by a
>   [write request](http-api.md#changing-the-schema).
> - The keys under Advanced tuning are best left at their defaults unless a
>   measurement says otherwise.

Secrets, `[storage]`, `[embedding]` and `[[sources]]` are in
[configuration](configuration.md), `[identity]` in [identity](identity.md),
and the other `[reader]` and `[writer]` keys in
[reader and writer settings](reader-writer.md).

## `[namespace]`

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | required | Namespace ID: lowercase letters, digits and `-`, at most 63 bytes. All objects live under it in the bucket. |
| `fts_positions` | `false` | Stores token positions in the full-text index of `searchable_text`, which a [`phrase`](http-api.md#matching-tokens) condition needs; the index grows, see [the size of the positions](#the-size-of-the-positions). A namespace without them answers a phrase with `400 invalid_argument`. Like the analyzer it is fixed when the namespace is created. |
| `analyzer` | `{ tokenizer = "simple", ascii_folding = false, max_token_length = 40, ngram_min_length = 3, ngram_max_length = 3, prefix_only = false }` | How the full-text index of `searchable_text` cuts a text into terms: the tokenizer, the language and the other settings of an [analyzer](#analyzer-of-a-full-text-index), set as `[namespace.analyzer]` with the keys `tokenizer`, `language`, `stop_words`, `ascii_folding`, `max_token_length`, `ngram_min_length`, `ngram_max_length` and `prefix_only`. Left out, it is the default of this row: the `simple` tokenizer, lowercase, tokens under 40 bytes, no stemming, stop words or folding, which is the analyzer of the namespace and is recorded in its policy. `fts_positions` is the one setting of the index that is not in it. Fixed when the namespace is created; see [the analyzer of the text](#the-analyzer-of-the-text). |
| `retrieval` | see below | Fusion weight and output bounds. |
| `rerank` | absent | Optional hosted reranker; absent makes no reranker calls. |
| `attributes` | `{}` | Typed attributes of the namespace: name to type, see below. |
| `attribute_indexes` | `{}` | Per-attribute filter and text indexes. See [attribute indexes](#namespaceattribute_indexes). |
| `vectors` | `{}` | Named vector attributes besides the built-in `vector`: name to `dimensions` and an optional `from` or `multi`, see below. |
| `write_api` | absent | Serves the [document write API](http-api.md#write-documents) and creates API namespaces, see below. |

### The analyzer of the text

```toml
[namespace.analyzer]
tokenizer = "unicode"
language = "german"
```

`[namespace.analyzer]` gives `searchable_text` the settings of an
[attribute's analyzer](#analyzer-of-a-full-text-index): the same keys, defaults
and limits. Every use of the text index follows it: the lexical lane, a
[`phrase`](http-api.md#matching-tokens) (with `fts_positions`), the
`highlights` of an excerpt and the choice of the excerpt, see below. A namespace
that sets none has the default analyzer: the `simple` tokenizer, lowercase,
tokens under 40 bytes. The analyzer's `language` stems and removes the stop
words of any of 18 languages; with `stop_words = []` as well it stems and removes
none. The four keys `fts_stem`, `fts_remove_stop_words`, `fts_ascii_folding`
and `fts_max_token_length`, which the analyzer replaces, are not accepted any
more: use `language`, `stop_words`, `ascii_folding` and `max_token_length`.

The `ngram` tokenizer is not offered for the text: attribute indexes inherit
the analyzer, an index of n-grams holds no positions for a `phrase`, and an
excerpt would match every sentence. It is a configuration error at `namespace.analyzer`.

Unlike the analyzer of an attribute, the analyzer of the text cannot change
once the namespace exists: it is part of the policy artifact the namespace
was created with, as `fts_positions` is, and a changed `[namespace.analyzer]`
in the file is ignored for an existing namespace. To change it, create a new
namespace.

The `highlights` of an excerpt are marked with the tokens of the analyzer, and
the excerpt itself is chosen with them: the passage holds the most distinct
tokens of the query, so with a language a passage with `Häuser` is found by
`haus`. A word the index drops (`max_token_length` bytes or more) or cuts (at `_`) is not
a token of the query, as it is not a token of the index. Highlights are the
tokens of the whole record, so a token the edge of the excerpt cuts is not
marked: with the `whitespace` tokenizer, an excerpt that ends at the `-` of
`cat-dog`, or at a no-break space (U+00A0) after `cat`, marks no `cat`.

### The size of the positions

`scripts/bench-fts-positions` builds the full-text index of the same corpus
twice with the real `fyrr writer serve` on local storage, once without and once
with `fts_positions = true`, and prints the bytes of the index files of each
and the growth. The corpus is the 5,183 abstracts of BEIR SciFact
(`BeIR/scifact` on Hugging Face), which the script fetches, with the title and
the abstract as one text. It writes them in one request, so the index is one
segment:

```sh
scripts/bench-fts-positions --binary target/release/fyrr
```

Measured on one laptop-class machine (20 logical CPUs), local storage, with the
CI build of commit `c63c373b` (the index size does not depend on the build
profile), `writer.threads = 2`: 5,183 documents of 7.77 million characters.

| `fts_positions` | Files | Index bytes | Of which postings | Growth |
| --- | --- | --- | --- | --- |
| `false` | 4 | 2,693,359 | 2,358,519 | 1.00 |
| `true` | 4 | 5,081,021 | 4,746,108 | 1.89 |

The positions about double the full-text index of this corpus: 2.39 MB more
for 7.77 MB of text, 31% of the size of the text. The growth follows the
number of token occurrences, so a corpus of longer documents grows alike; turn
the setting on only for a namespace that needs phrase queries.

### `[namespace.attributes]`

```toml
[namespace.attributes]
created = "datetime"
priority = "int"
groups = { array = "string" }
```

A namespace can declare up to 128 typed attributes when it is created. The
types are `string`, `int` (64-bit signed), `uint` (64-bit unsigned), `float`
(64-bit), `bool`, `datetime` (UTC microseconds, like `updated_at`), `uuid`
(8-4-4-4-12 hexadecimal digits in requests, either case; stored in 16 bytes)
and `bytes` (base64 in requests, at most 4096 characters). A `datetime` is an
RFC 3339 string whose year in UTC is 0000–9999. Leap seconds are refused.
An array is
`{ array = "<type>" }` of any type but `bytes`: a JSON array of values of that
type, none of them `null`. These types are declared: only a `string`, `int`,
`float` or `bool`, or an array of one of them, is
[inferred](#inferred-attributes) from the first value of an attribute that is not
declared. The first content publication
creates a nullable column for each declaration. The
[`filter` argument](mcp-tools.md#filters) can compare those columns. The
[document write API](http-api.md#write-documents) supplies their values.
Connector rows leave them null, so a range comparison such as `priority >= 3`
returns no hits on those rows. Use the `attributes` argument to match the
`key=value` string labels supplied by
[connector documents](connectors/authoring.md#documents).

A namespace created for connectors also declares five attributes itself:
`title`, `team` and `status` (`string`), `labels` (an array of `string`) and
`created_at` (`datetime`), the fields of a connector document's metadata. They
count toward the 128, are filtered and sorted by like any other attribute, and
are not stored in the document's metadata. A file cannot declare them with
another type. The `title` also has a full-text index, so that a request can rank
by it with [`query_attributes`](http-api.md#matching-tokens); an entry for
`title` in `[namespace.attribute_indexes]` replaces that default. A namespace written through the API has none of them. A
namespace created without them is refused: recreate it under a new name and
sync its sources again ([operations](operations.md#upgrades)).

By default a `string`, number, `datetime` or `uuid` attribute gets a B-tree index, a
`bool` a bitmap index and an array a label-list index. A `bytes` attribute has
no index: it is stored, and cannot be filtered or sorted by. A reader opens
each index. Identical small files share a download. In the one-document
fixture, 64 declared but unset attributes added 8 downloads on a cold open
(CI budget of 16). Populated columns can have distinct index files.

### `[namespace.vectors]`

```toml
[namespace.vectors.image]
dimensions = 512

[namespace.vectors.title_vec]
dimensions = 1024
from = "title"
```

Every namespace has the built-in `vector`: the embedding of a record's text, or
the vector a row carries, of the `[embedding]` dimensions. A namespace written
through the [document write API](http-api.md#write-documents) can declare more
vector attributes when it is created, for example the embedding of a title or of
an image next to that of the text. Each is a nullable column of its own, with
`dimensions` (a multiple of 8, 8 to 8192; a name is not `id`) and a vector index of its own, built
as the index of `vector` is: the namespace's `dense_metric`, `dense_element`,
`dense_rq_bits` and `dense_partition_rows` apply to all of them. At most 16
([`MAX_VECTOR_ATTRIBUTES`](limits.md)) can be declared. A reader opens an
attribute's index when it first searches it, which costs 2 storage requests (2.00
measured with 16 attributes; the storage request budget test holds it), so the
first search of every attribute costs 32, within the 37 requests of opening a
namespace and answering its first search. Each index is also built and updated
with every publication. The name follows the rules of an attribute's, and no
attribute, no built-in column and no `text_attribute` has it. The declaration is
fixed for the life of the namespace (`409 namespace_settings_fixed`).
Maintenance encodes the vectors of a fragment whole, in one step. An encode
step is budgeted for a fragment of 50,000 rows, the most rows one write request
lists, up to 1,024 dimensions with the default `step_max_duration`: against
the largest model it fits about 63,700 vectors of 1,024 dimensions and 22,500
of 8,192, and fewer with a shorter `step_max_duration`. The step that trains a
model encodes with half that budget, so it can exceed it already at 1,024
dimensions. A step over its budget (above 1,024 dimensions, a larger fragment,
long lists of a `multi` attribute, or one that trains) can run past
`step_max_duration`. It is then ended, unless its publication is already under
way, and that writer process skips the index for the rest of the run and until
the next content publication
([`[writer.maintenance]`](reader-writer.md#writermaintenance-writerserve)).

`from` names a declared `string` attribute. A row that carries no vector for
the attribute and has a value for `from` gets the embedding of that value, made
by the writer with the namespace's `[embedding]` model, so `dimensions` must be
the model's. Without `from`, a row carries its vector or leaves the attribute
null. A row that leaves it null, or has no value to embed, is not returned by a
search of that attribute. A search names the attribute with
[`vector_attribute`](mcp-tools.md#search); the built-in `vector` is searched
when it names none. A vector attribute is searched, not returned, and the
[recall](http-api.md#recall) of a namespace measures the built-in vector only.

A search of a vector attribute asks Lance for the nearest rows of its column
under the same permissions and filters as a search of `vector`, and is checked
row by row against them. Lance probes the [namespace's configured number of
partitions](#tune-vector-search-for-a-namespace) directly, without the built-in
vector's partition maps. A request with a filter or a text query scans the
selection directly. A text query selects the rows that have a vector.
If the index returns fewer rows than requested, the reader scans the selection
again. The cost grows with the selection, as an `exact` search does. An
attribute with no vectors yet has no index, so a search reads the column.
The commit that brings its first vector builds the index.

`multi = true` makes the attribute hold a list of vectors of `dimensions`
numbers in each row, for a model that represents a document by one vector per
token (late interaction):

```toml
[namespace.vectors.tokens]
dimensions = 128
multi = true
```

A row carries its vectors as a list of vectors (`"tokens": [[...], [...]]`);
`null` or an empty list leaves it null, and a list of numbers or a vector of
other dimensions is `400 vector_invalid`. Lance supports a list of vectors only
under the cosine distance, so a namespace whose `dense_metric` is not `cosine`
refuses one (`vector_attribute_metric_invalid` in the configuration, `400
settings_invalid` from the write API), and `multi` has no `from`: the namespace's
model embeds one text into one vector. A search takes
[`vectors`](mcp-tools.md#search), 1 to 32 vectors of the attribute's dimensions,
instead of `vector`, and Lance scores it as one query: a row's score is the sum,
over the query vectors, of the best cosine similarity to any vector of the row.
The index is built as the others. Lance picks candidate rows by their quantized
codes, then reads the stored vectors of the best of them, about as many rows as the
[refinement](#refinement) rescores, and scores those exactly:
a returned score is exact, but a row whose codes score it too low can be
missing, and `exact: true` scans instead of probing. A query therefore reads
every vector of each rescored row (2 bytes per dimension, or 4 with
`dense_element = "f32"`), so its cost grows with the vectors per row. A request of several
queries (`queries` or `sub_queries`) reserves memory for the 1,200 rows it may rescore, each
of the longest list a row of the attribute has held (each publication records it, and a copy
keeps its source's), or for all the vectors the data files have room for if those are fewer
or the longest list is not known. The queries run one after the other; while one of them scans
rows flat (a filter, `exact`, or the rows no index answers for yet), the request also reserves
what that scan holds at once, and answers `busy` when it does not fit. Lance decodes batches of
about 1 MiB of vectors, 64 to 1,024 of them (rows of a multi-vector attribute: as many as hold
that many vectors at the longest list), one batch ahead, computes the distances of one batch
on each compute thread, and keeps up to 2,400 rows in its top-k; the vectors count at the bytes
of `dense_element`, and never more than the table holds. Batches of 1,024 rows of 128
dimensions, one ahead, answered as fast as Lance's default ones decoded on every thread, or
faster, on 3,000,000 rows; smaller ones were up to 60 % slower. A namespace with fewer vectors than Lance trains an
index from (a few hundred) is scanned. The partitions of the index are sized by
the rows that hold vectors, not by the vectors in them.

### `[namespace.attribute_indexes]`

```toml
[namespace.attribute_indexes.status]
index = "bitmap"

[namespace.attribute_indexes.note]
index = false
ngram = true
```

Omit `index` on creation or set it to `true` for the type default. For a
`string` this is a B-tree. Pin `"bitmap"` for a status with a few repeated
values. With many distinct values a bitmap can take more space and slow down
range filters. Pin `"btree"` for a field such as an external reference.
Only a scalar `string` accepts these names. A pin survives growth and
compaction. Set `index` to `true` in a schema request to clear it, or to
`false` to scan. The attribute keeps its type and uses the same filters.

`full_text` and `ngram` independently enable text indexes and default to
`false`. A `string` attribute may have both. An array of strings may have
`full_text`, which indexes one document per element, so that a match never
spans two elements. An entry names a declared attribute
and asks only for what the type can have, else the schema is
refused (`settings_invalid` over HTTP). Each index is one more storage request
or two when a reader opens the namespace, and one more index to build and to
update with every publication.

An attribute without an index is still filtered and sorted by: the reader
scans its column, fragment by fragment, and the request deadline (`deadline_ms`,
10 s by default) bounds the scan like any other work of the request. That is
cheap on a small namespace and costs the time of reading the column on a large
one, so leave `index = false` to attributes that are rarely filtered. The n-gram
index answers the `contains` and `matches` filters on a `string`
([text tests](mcp-tools.md#text-tests)); the full-text index is built and kept,
and no filter operator reads it yet.

A full-text index takes the analyzer of the namespace's text, as the text index
of the documents does (its [`[namespace.analyzer]`](#the-analyzer-of-the-text),
), unless it sets an
[analyzer](#analyzer-of-a-full-text-index) of its own.

A new namespace's first publication builds every index its schema asks for.
After that the attributes and their indexes change by a
[schema request](http-api.md#changing-the-schema): the manifest of a publication
records the indexes that are built. The next maintenance builds missing
indexes and replaces ones whose kind changed. The previous index serves
until the replacement publishes, even if a build fails. A rebuild holds the
namespace lease for a [maintenance step](operations.md#maintenance-and-waiting-writes).

A name is a lowercase letter followed by lowercase letters, digits and `_`, at
most 128 bytes; a built-in column name or a name starting with `_` is refused.
The schema is recorded in the namespace and in every content manifest. Like the
other settings it is fixed for the life of the namespace, but for new attributes
and the indexes of attributes, which a
[write request](http-api.md#changing-the-schema) changes on a namespace that
exists. A type is never changed and an attribute is never removed.

The document write API refuses a value that does not fit its type with a named
error: `attribute_type_mismatch`, `attribute_value_invalid` or
`attribute_value_too_large` (a `string` over 4096 bytes). A schema is refused
with `attribute_limit_exceeded` (a 129th attribute), `attribute_name_invalid` or
`attribute_name_reserved`. No namespace that the write API writes is created with `id` (the key of a row) as an attribute or as its `text_attribute`: the request is `400 settings_invalid`, and `fyrr writer namespace create` fails with `settings_invalid`.

### Inferred attributes

An upsert or a patch written through the API to a namespace that has published may carry an
attribute that the schema does not declare. The attribute takes the type of its
first value: `string`, `int`, `float` or `bool`, or an array of one of them by
its first element. An integer literal outside the signed 64-bit range cannot
declare an attribute. The writer returns `attribute_value_invalid` before
changing the schema. Declare `uint` explicitly to store larger unsigned integers.
A `datetime`, `uint`, `uuid` or `bytes` attribute is declared,
as a string is never taken for a date. It is added to the schema as a
[schema request](http-api.md#changing-the-schema) adds one, before the rows are
published: a nullable column that reads `null` for the rows written earlier,
with the default indexes of its type, which the next maintenance builds. The
manifest of the publication lists it with the others.

The first type committed under a name stays. A later value of another type, in
the same request or in another, is refused with `attribute_type_mismatch`, and the
writer makes every check of the rows before it declares the attribute: a request
refused by those checks declares nothing. A write that the committer refuses
later (`409 rejected`, for instance a write by filter that matches too many
documents) or that fails for a reason of the service (the embedding provider is
down, `503`) leaves the inferred attribute declared, nullable and empty. Another
writer that adds attributes to the namespace at the same moment can make the
request `503 busy` before anything of its rows is written: send it again. The bound of 128 attributes, the rules
for a name and the limit on a value hold for inferred attributes as they do for
declared ones. A `null` or an empty array infers nothing: such a value for an
attribute that is not declared is `400 attribute_undeclared`, as is any
undeclared attribute in `patch_where.set`, which infers nothing, or written to a
namespace that has no publication yet, whose
schema stays what its creating request declared. The filters, `order_by` and
`include` of a query take an attribute only once it is declared.

### Analyzer of a full-text index

```toml
[namespace.attribute_indexes.title]
full_text = true
[namespace.attribute_indexes.title.analyzer]
tokenizer = "unicode"
language = "german"
ascii_folding = true
```

`analyzer` sets how the full-text index of an attribute cuts a text into terms,
instead of the analyzer of the namespace. With `full_text = false` it is kept and
not used; after `full_text` is switched on, the index that the next maintenance
publishes is built with it. A type that can have no full-text index takes none.
The keys it does not set have the defaults below, not the namespace's. A text is
always lowercased. Every key is optional.

| Key | Default | Meaning |
| --- | --- | --- |
| `tokenizer` | `simple` | `simple`: runs of letters and digits, so a run of Chinese, Japanese or Korean characters is one token. `whitespace`: runs of characters that are not ASCII white space (space, tab, line feed, form feed, carriage return), so a no-break space is inside a token. `unicode`: Unicode word segmentation, which finds the words of Chinese and Japanese text by a dictionary and cuts what it does not know into what it does. `ngram`: substrings of the whole value, which cross spaces. |
| `language` | absent | One of the languages below: stems the terms and removes the stop words of that language. Absent: no stemming and no stop words. |
| `stop_words` | absent | A list of at most 1024 words of 1–64 bytes that is removed instead of the language's. A word is compared with a term after it is lowercased and stemmed. With a `language`, `[]` removes none: stemming alone. |
| `ascii_folding` | `false` | Folds accented letters to ASCII, `é` to `e`. |
| `max_token_length` | `40` | 1–1024: a token of that many UTF-8 bytes or more is dropped, so the default keeps tokens of up to 39; an n-gram is a token too. |
| `ngram_min_length` | `3` | 1–16: shortest n-gram; only with `tokenizer = "ngram"`. |
| `ngram_max_length` | `3` | `ngram_min_length`–16: longest n-gram; only with `tokenizer = "ngram"`. |
| `prefix_only` | `false` | Only the n-grams that start the value; only with `tokenizer = "ngram"`. See [`contains`](http-api.md#matching-tokens). |

The `ngram` tokenizer keeps every n-gram, so it takes no `language` and no
`stop_words`, and its index holds up to `ngram_max_length - ngram_min_length + 1`
terms per character of the value: it is several times the size of a word index.
With `unicode` and a `language` but no `stop_words`, the stop words removed are
those of every language the pinned Lance knows, not only the language's; give
`stop_words` to remove exactly the words you want.

Dictionary tokenizers for Chinese, Japanese and Korean are not
offered; `unicode` is the one that segments them.

The languages are `arabic`, `danish`, `dutch`, `english`, `finnish`, `french`,
`german`, `greek`, `hungarian`, `italian`, `norwegian`, `portuguese`,
`romanian`, `russian`, `spanish`, `swedish`, `tamil` and `turkish`: the 18 that
the pinned Lance has a stemmer and a stop-word list for.

A [schema request](http-api.md#changing-the-schema) changes the analyzer of an
index that exists. The request is published at once and the index stays as it
was built: a reader keeps serving it. The next maintenance (`fyrr writer serve`
starts it when the manifest records another analyzer than the settings, `fyrr
writer maintain` runs it by hand) builds the index again and publishes it, and
a reader moves to it with that publication. The rebuild reads every row of the
attribute, so it takes the time of building the index of a namespace that size.

### `[namespace.write_api]`

```toml
[namespace.write_api]
text_attribute = "text"
open = false
```

Present, it makes this process serve the
[document write API](http-api.md#write-documents) (which needs
`[writer.serve.admin]` and the committer) and gives a namespace created from
this file or through the API its documents from the API alone: no
`[[sources]]`, and a connector namespace refuses an API write. The keys are the
defaults of a new namespace, recorded in it and fixed for its life.

| Key | Default | Meaning |
| --- | --- | --- |
| `text_attribute` | `"text"` | The key of a row that holds its text, which is embedded when the row carries no `vector`, full-text indexed and returned as the content of its record. Not one of `attributes`, and not `id` for a namespace that is created. |
| `open` | `false` | `false`: a row is readable by the reader tokens it names and a row without any by nobody. `true`: every authenticated subject of the deployment reads every row, and a write that names `readers` is refused (`400 readers_not_enforced`). |

### `[namespace.retrieval]`

A hybrid query takes up to 75 candidates from the dense lane and 200 from the lexical one,
and its answer holds as many of the fused hits as its `limit` asks for (at
most 75).

When both lanes have hits and positive weights and the dense lane fills its
75 slots, the reader measures how much closer each neighbor is than the last
one. It divides these distance gains and the BM25 scores by the L2 norm of
their respective lists. A lane with zero norm shares its contribution equally.
This keeps a single matching identifier competitive and gives less credit to
a term that matches many records equally well. The reader divides both lists
by their shared maximum before weighting them, so relevance stays in the
0–1 range before boosts.

With fewer dense candidates, an empty lane or a zero weight, each lane uses
the logistic function of its standardized scores. Vector-only queries skip
fusion.

| Key | Default | Range | Meaning |
| --- | --- | --- | --- |
| `dense_weight` | `0.5` | 0–1 | Weight of the dense lane in fusion; lexical gets the rest. |
| `source_cap` | `2` | 0–75 | Soft cap of documents per source; `0` disables it. With [`group_documents: false`](http-api.md#grouping-and-caps) it counts records. |
| `max_documents` | `75` | 1–320 | Unique documents in a multi-query response. |

### `[namespace.rerank]`

| Key | Default | Meaning |
| --- | --- | --- |
| `endpoint` | required | HTTPS endpoint of the reranker (loopback HTTP is allowed for a local [provider](architecture.md#terms)). |
| `model` | required | Model name sent to the provider. |
| `api_key` | absent | `{ env = "VAR" }`. |
| `candidates` | required | Authorized fused documents to rerank before the request limit (1–75). |
| `weight` | required | 0–1 blend of reranker order (1) and fusion order (0). At 0 the reader skips the provider call and its spend reservation. |
| `deadline` | required | One deadline for every provider call of a search (1ms–300s). |
| `spend_limit_microusd` | required | Process-lifetime cap for the namespace, in millionths of a US dollar. Reservations are not refunded. |
| `max_call_cost_microusd` | required | At least 1: operator-attested cost bound of one request; reserved before each call. |
| `text_chars` | absent | 200–32768: send the window with the most distinct query terms instead of the whole record. |

A namespace records only what decides its results: `model`, `candidates`,
`weight` and `text_chars`. `endpoint`, `api_key`, `deadline` and the two spend
keys are process configuration: change them in any process's file. A process
that serves or writes a namespace with a reranker needs `[namespace.rerank]`
for them, and a reader without it refuses the namespace: `fyrr reader check` and
the start of a reader fail with `incompatible_index`, and a running HTTP reader
answers `503 authorization_unavailable` with `Retry-After: 1` for such a namespace
in the request path, also when it is repeated.

Each search batch runs up to four reranker calls at once. Preparation
and all calls share one deadline. While waiting for the provider, the
request keeps its publication pinned and releases its native execution
slot so another request can run. It reacquires a slot before fetching
the results. The reader never retries calls or follows redirects.

## Advanced tuning

These keys change the vector index, probing and reader memory. Leave them
at their defaults unless a measurement says otherwise.

### Refinement

The dense lane first finds candidates through the vector index, then rescores
them with their stored vectors. By default the pool starts at four times the
75 candidates. The partition-map path for a one-bit built-in vector uses the
square root of the rows the probes inspect (at most the selected rows),
bounded between four and sixteen times the 75 candidates. A request filter can
deepen it to sixteen times ([dense search under a request filter](#dense-search-under-a-request-filter)).

For an unfiltered one-bit cosine search with access to every indexed row
and no unindexed tail, the reader can fetch fewer stored vectors from that
pool. For the full ranking window it keeps at least 300 candidates and all
estimated distances within `4 / sqrt(dimensions)` of the 75th distance in
relative terms. At 1,024 dimensions the margin is 12.5%.

A single vector-only search for up to ten results can narrow that window
before and after mirror warmup. This requires a single source, one record
per document and no boosts, caps or reranker. For a positive tenth estimated
distance the reader applies the same relative margin to that distance.
It stops at 600 candidates unless more candidates tie there. Before warmup,
if the original pool covers at least half the table, the reader keeps the
original read ranges to avoid extra requests and scores only the shorter
prefix.

With every stored code readable and no `reader.nprobes` or namespace
tuning table, the reader keeps at least 40 candidates (four pages of ten).
When fewer than 76 estimates fit the margin, it includes the next row
outside the margin to reduce retries on identical vectors. When the pool
shrinks, it reads keys for the ten best rescored rows and all ties at tenth
place. A pinned probe count or namespace table keeps the minimum at 76,
one beyond the 75th row to detect a tie at the exact cutoff.

A warm hybrid page of fewer than 75 hits keeps the full 75 neighbors
for fusion. Under the same layout, access and tuning conditions, it
rescores the nearest 300 estimates and any ties at 300 when the 75th
estimated distance is positive. The `/recall` endpoint keeps the usual
full-window margin.

These rules keep ties at the chosen boundary. They can miss neighbors when
the index underestimates their rank. An approximate hybrid page can
therefore change after warmup, and an approximate top ten can differ from
the first ten hits of a larger request.
If all rescored rows qualify at the exact cutoff, the reader retries with
the original pool. Setting `rescore_candidates` disables the reduction.
Explicit exact searches bypass both partition routing and refinement.

### `[namespace]` vector index

| Key | Default | Meaning |
| --- | --- | --- |
| `dense_rq_bits` | `1` | 1–9: RaBitQ bits per dimension of the vector index. More bits make the index candidates closer to the exact order at the cost of a larger index. The value is recorded when the namespace is created and fixed for its life. To change it, create a new namespace. |
| `dense_partition_rows` | `550` | 32–4096: target rows per partition of the vector index. Smaller partitions scan fewer rows per probe but give more centroids to route over and a costlier index build; larger ones do the opposite. The value is recorded when the namespace is created and fixed for its life. To change it, create a new namespace. As a namespace grows, maintenance gives its index a model of more partitions: when the vectors of a column ask for twice the partitions the newest model has, one step trains a model of that many partitions on a sample of 64 vectors per partition, and later steps encode the older segments against it, each within [`writer.maintenance.step_max_duration`](reader-writer.md). The segments serve all the while, each with the model it has. The partitions are counted by the vectors the index holds, not by the rows, so a vector attribute that few rows hold gets partitions of the target size too. A model grows to at most the partitions whose training fits half a step: Lance's ceiling of 4,096 at 128 dimensions (reached at about 2,250,000 vectors), and about 1,720 at 1,024 dimensions by default. When more writes land between two runs than that, the model grows to that limit in one step; near it, a model grows only for a quarter more partitions or more, since every row is encoded again. A compaction that rewrites, or a write that removes, every fragment an index answers for encodes the rows against the model the index has. Beyond it a partition holds more rows than the target: more than twice it above 4,500,000 vectors at 128 dimensions, and above about 1,900,000 at 1,024. |
| `dense_metric` | `cosine` | `cosine`, `squared_l2` or `dot`: the distance the vector index, the partition routing, the rescoring and the [recall](http-api.md#recall) measure, and the one the embeddings were trained for. `cosine` ignores the length of a vector; `squared_l2` is the squared Euclidean distance; `dot` ranks by the dot product, so a longer vector ranks higher. Recorded when the namespace is created and fixed for its life, reported by the [namespace report](http-api.md#namespace-report). To change it, create a new namespace. Lance's IVF_RQ index supports all three. |
| `dense_element` | `f16` | `f16` or `f32`: the type a vector is stored in. `f16` halves the column and rounds each number to 16 bits; `f32` keeps the number as sent. Fixed like `dense_metric`. A vector must be finite and not zero; a 16-bit one must also stay so after rounding, so a number of magnitude 65520 or more (it rounds to infinity) is refused (`400 vector_invalid`) by an `f16` namespace and kept by an `f32` one. No number may exceed 1e6 in magnitude, so that a distance of the widest vector stays finite inside the index, and the squares of a vector must sum to a normal 32-bit number (a vector of numbers near 1e-20 or smaller is refused): `400 vector_invalid`. A vector that an embedding provider returns is checked the same way for the namespace's type. Lance's IVF_RQ index builds over both; 8-bit integer and 64-bit float vectors are not offered. |

### `[reader]` search and memory

| Key | Default | Meaning |
| --- | --- | --- |
| `nprobes` | `256` or `192` [automatically](#tune-vector-search-for-a-namespace) | Set 1–65536 to choose the minimum number of readable partitions searched per index segment. The reader searches all readable partitions if fewer exist. A caller who may read only part of the rows searches more partitions, nearest first. See [callers who read few rows](#callers-who-read-few-rows). |
| `probe_widening` | `0.35` | 0–1: how far a caller who may read only part of a segment's rows searches beyond `nprobes` partitions when the search has no request filter. With share *s* of the segment's indexed rows readable, the walk can stop once it has taken `nprobes` × (1 ÷ *s*)^`probe_widening` partitions, rounded up, and they hold the rows the search asks the index for; see [callers who read few rows](#callers-who-read-few-rows). `1` turns that stop off. |
| `vector_search` | `{}` | [Tune partition selection and rescoring for individual namespaces](#tune-vector-search-for-a-namespace). |
| `memory_max_bytes` | `2304MiB` | Memory budget for native caches, publication preparation and requests. Must exceed both 128 MiB and `dedup_max_bytes`. |
| `dedup_max_bytes` | `128MiB` | Process-wide limit for [document deduplication](http-api.md#aggregate). At least 4 KiB, rounded down to whole 4 KiB pages. |

#### Measure reader startup and query embedding

Run this from the checkout with Python 3, NumPy and a full build at
`target/release/fyrr` (or pass `--binary PATH`). The driver
writes a seeded 1,000-row namespace through the HTTP writer, runs maintenance
and starts the HTTP reader on local storage. All embedding
requests go to a loopback provider in the driver. To compare with a slower
provider, repeat the same run with a delay in milliseconds.

```sh
scripts/bench-scale --reader-caches 3 --queries 24 > baseline.json
scripts/bench-scale --reader-caches 3 --queries 24 --provider-delay 50 > delayed.json
jq '.reader_caches.cases' delayed.json
```

Each pair starts a process with an empty mirror (`empty`), waits for full
warming and the first answer, then restarts on that populated mirror
(`restart`). The pairs share one publication, the largest `--memory` budget
and the same seeded queries. The driver clears the mirror between pairs.
The OS page cache can persist. Use one client and a fresh load per run.

| Case suffix | Clock | Storage counters |
| --- | --- | --- |
| `_ready` | From launch to the first HTTP 200 from `/readyz` | Since launch |
| `_first` | First text query after readiness. `since_start` also measures launch to first answer | Change around that query |
| `_warm_ready` | From launch to the first observed `warm_ready: true`, polling through the first query | Since launch |

These intervals overlap. A small reader may already be warm at readiness.
The driver sleeps 5 ms between probes. Query latency runs from connection
establishment through reading the body, excluding the connect time.

After both milestones on each restart, the driver sends 24 more distinct
texts one at a time. Each text gets three requests in order, first
`unseen`, then an identical `repeat`, then `supplied` with the same text and
the exact vector the provider returned. This gives 72 samples per warm case.
Later requests can benefit from earlier retrieval work too.

Each case reports successful samples (`n`), `errors`, nearest-rank
`p50_ms` and `p95_ms`, and summed `storage` counters from `/metrics`.
Divide `object_store_requests_total` by `n` for backing reads per sample.
`mirror_hits_total` counts reads served locally. Query deltas can include
background work such as warming. Query cases also count embedding POSTs
(`provider_calls`). When present, `provider` times those calls at the handler
through writing the reply. Embedding and retrieval can overlap, so subtracting
provider time from query latency cannot isolate retrieval.

Use only successful runs. The driver stops at the first error and writes a
partial report. The `errors` field flags a failed case and cannot estimate
an error rate. A changed publication, degraded answer, different ranked IDs
or scores within a triple, or unexpected provider activity stops the run.
Expect one call for each first or unseen text and zero for repeats and
supplied vectors.

#### Tune vector search for a namespace

With no `reader.nprobes` and no tuning table for the namespace, the
reader normally starts at 256 partitions. It can rank partitions by cosine
similarity for unfiltered vector-only pages of up to ten hits (before and
after mirror warmup) and for warm hybrid pages of fewer than 75 hits.
If the nearest eight centers are clearly separated from the 128th, it
starts at 192. Otherwise it keeps 256. The walk can still widen to reach
its row target. This trades some recall on individual queries for less
work. The initial candidate budget still uses 256.

Automatic routing requires full access, a single source with one record
per document and a fully indexed one-bit cosine model shared across
segments with more than 256 partitions each. Exact searches, named vectors,
boosts, caps and reranking keep their usual routing. Set `reader.nprobes = 256`
to keep the standard squared Euclidean order and floor.

To tune one dataset, add a table under `reader.vector_search` with its
exact namespace name. Even an empty table disables automatic probe
selection for that namespace. These settings affect only `articles`.

```toml
[reader.vector_search.articles]
nprobes = 224
rescore_candidates = 96
cosine_routing = true
```

- `nprobes` (1–65536) replaces `reader.nprobes` for this namespace. Omit
  it to inherit that value or 256 if unset. A higher floor searches more
  partitions and can increase recall, latency and storage reads.
- `rescore_candidates` (76–1200) selects how many approximate candidates
  to rescore initially with stored vectors on the warm, unfiltered primary
  index, including its part of a hybrid query. Keep at least one candidate
  beyond the internal 75-result window to detect ties. Ties and unindexed
  rows may increase the work. Filters, exact scans, named vectors and the
  native fallback keep their existing refinement rules. Omit this field
  to let the reader choose the initial pool automatically.
- `cosine_routing` (default `false`) orders partitions by the angle between
  the query and each partition center. With the table present, `false` or
  omission uses squared Euclidean distance. The orders can differ when centers have
  different lengths. This option applies only to warm, unfiltered searches
  of the primary cosine index, including the vector part of hybrid searches.
  The reader keeps the default order for any segment with an undefined
  angle. Scoring within each partition and final distances for the same
  vectors stay the same. Try this option alone first. If recall improves,
  lower `nprobes` in small steps and measure latency and recall again.

Restart each reader serving the namespace to apply changes. There is no
index rebuild. A smaller pool can miss relevant hits or change hybrid
ranking. Check latency and recall on representative queries and grants
before rolling out changes. The example values are illustrative.

#### Callers who read few rows

A caller's rows are spread over many partitions, so the `nprobes` nearest
partitions that hold any of them may hold only a few. The dense lane therefore
keeps searching partitions in order of distance, skipping those without a row
the caller may read. In each index segment it first takes `nprobes` such
partitions, or all of them if fewer exist. After that, before it takes the
next one, it stops if one of these holds:

1. The partitions taken hold at least indexed rows × `nprobes` ÷
   partitions, rounded down, of the caller's rows: as many as `nprobes`
   partitions of average size hold of all rows.
2. At least *L* = `nprobes` × (1 ÷ *s*)^`reader.probe_widening` partitions,
   rounded up, are taken, and they hold at least as many of the caller's rows
   as the search asks the index for (its rescore pool, see
   [refinement](#refinement)), or all of the caller's rows in the segment if
   it has fewer. *s* is the share of the segment's indexed rows that the
   caller may read. This rule applies only when *s* is above 0 and below 1,
   `probe_widening` is below 1 and the query has no request filter.

It also stops when no partition that holds one of the caller's rows is left.

In a segment whose indexed rows it may all read, the second rule does not
apply: the caller searches `nprobes` partitions, or more when the nearest ones
are smaller than average. The indexed rows of a segment also count rows no
caller reads: rows deleted since the index was built, the state markers the
writer keeps for deleted documents, and the rows of a retired source until it
is purged. They lower *s* for every caller, so the second rule can apply to a
caller who may read every document. With a share *d* of such rows, the first
rule needs about `nprobes` ÷ (1 − *d*) partitions of average size, and *L* is
`nprobes` × (1 ÷ (1 − *d*))^`probe_widening`: at the defaults (`nprobes` 256,
`0.35`), *L* is 257 against about 259 at 1 %, 266 against about 284 at 10 %
and 291 against about 366 at 30 %.

The second rule cuts a walk short when it stops the walk while the first rule
would not have, with partitions that hold the caller's rows left. A pass of a
search in which it cut the walk of any segment short is that search's last
pass: when the rows at the cutoff of its pool all tie, it does not double the
pool and search again, as other passes do up to sixteen times the candidates
the lane takes; it chooses among the tied rows by document key and counts the
tie in `dense_tie_bound_hits` of its telemetry. The passes before it search
the same partitions as with `probe_widening = 1`. Compared with
`probe_widening = 1`, a query therefore makes no more passes, searches in
each segment and pass a prefix of the same pass's partitions, and rescores no
more vectors. Which rows it finds and rescores can differ, so the vector, key
and document pages it reads can differ in either direction: on a reader whose
local copy is still filling, one query can request a page from storage that
the other setting would not. A query whose walk was cut short in no segment
searches and answers as with `probe_widening = 1`.

The first rule alone makes a caller who may read a small share of the rows
search about `nprobes` ÷ *s* partitions, and one whose few rows are spread over
most partitions search most of the index: the cost of its query grows with
the partitions that hold its rows, not with `nprobes`. The second rule can end
such a walk earlier. *L* is where it can first end it: with the default
`0.35`, about 2.24 × `nprobes` for a caller who may read a tenth of the rows
and about 5 × `nprobes` for one who may read a hundredth. Past *L* the walk
goes on until the partitions taken hold the rows of the rescore pool, so a
caller with few rows in each partition can search more than *L* partitions; it
never goes past the point where the first rule ends it. This trades recall for
latency: the caller's nearest rows in partitions after the stop are not found.
`0` sets *L* to `nprobes`; `1` turns the second rule off, so only the first one
applies.

#### Dense search under a request filter

A search with `sources`, `authors`, `updated_after` or another filter ranks
only the rows that pass both the caller's permissions and the filter. The dense
lane takes whichever of two paths reads fewer bytes:

- **Exact scan:** reads the stored vector of every selected row and returns
  the exact top candidates. Its cost grows with the selection.
- **Vector index:** reads the compressed code of every row in the partitions
  it probes, plus the stored vectors of the rescored candidates. It probes
  partitions nearest first, as for [callers who read few rows](#callers-who-read-few-rows),
  until they are expected to hold as many selected rows as `nprobes`
  partitions of average size hold. Only that first rule applies:
  `reader.probe_widening` does not end the search of a filtered query. The estimate assumes the selected rows
  spread over partitions like the caller's readable rows.

The index rescores the usual pool (see [refinement](#refinement)), or with one-bit
codes 16 stored vectors per candidate when the compressed distances are flat: the
75th of them lies at least halfway from the nearest to the 300th. A filter that
excludes the rows near the query leaves rows that are all about as far as each
other, which one-bit codes cannot order. The choice of the path counts the usual
pool, so near the point where both cost the same the index can read the bytes of up to
900 stored vectors more than the exact scan. A filtered query holds 1,200 vectors more
often than without this rule (37.5 MiB at 8,192 dimensions of `f32`), and a single query
holds them outside any memory reservation of its own, as it could before when its
candidates tied.

When a filter leaves at most 300 readable rows, the initial rescore pool
alone covers the selection (75 candidates × 4). The reader scans it exactly,
regardless of the requested result limit. Over HTTP this skips building the
caller's partition map. A later search that needs the map pays that cost.

For larger selections the reader compares the estimated costs. If it picks
the index, the candidates are approximate. More bits per dimension
(`dense_rq_bits`) make the codes
larger and keep more selections on the exact scan. If the index returns fewer
candidates than wanted, the request is answered by the exact scan. Rows the
filter or the permissions exclude are never scored.

##### Recall under a filter, measured

`scripts/bench-filtered-recall` drives the real `fyrr writer serve` and
`fyrr reader serve` on local storage: 100,000 rows of 128-dimension
(`f16`, `cosine`) vectors in 200 clusters, written in two requests (two
vector index segments), default `nprobes`, `limit` 10. A filter keeps the rows
below a bound of an integer attribute. `spread` values are an even sample of
every cluster; `clustered` values are whole clusters, so the kept rows sit in
a few partitions. Recall@10 is the share of the answer of the same request
with `exact: true` that the default request returns, averaged over 200 queries
that do not depend on the filter. Measured on one laptop-class machine (20
logical CPUs, 31 GiB), local storage, not object storage, with Lance 15.0.0. "Before" is
the reader that always rescores 300 rows here, at commit `a17c45e0`, on the same data,
index and queries. The two readers ran in turns, twice on each of three index builds:
two of seed 1729 and one of a held-out seed (4242). Within a build every recall
repeated exactly. The table is the first build:

| Filter keeps | Values | Recall@10 mean | Queries under 0.90 | Lowest | Rescored, mean | Rows read | Rows read by the exact request |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 100% | none | 0.989 | 3 of 200 | 0.70 | 316 | 592 | 100,093 |
| 50% | spread | 1.000 | 0 | 1.00 | 300 | 707 | 100,090 |
| 10% | spread | 1.000 | 0 | 1.00 | 76 | 16,933 | 16,933 |
| 1% | spread | 1.000 | 0 | 1.00 | 76 | 2,216 | 2,216 |
| 0.1% | spread | 1.000 | 0 | 1.00 | 76 | 2,834 | 2,834 |
| 50% | clustered, before | 0.944 | 37 of 200 | 0.50 | 300 | 609 | 50,108 |
| 50% | clustered | 0.990 | 2 of 200 | 0.80 | 1,187 | 3,755 | 50,108 |
| 10% | clustered | 1.000 | 0 | 1.00 | 76 | 10,216 | 10,216 |
| 1% | clustered | 1.000 | 0 | 1.00 | 76 | 1,077 | 1,077 |
| 0.1% | clustered | 1.000 | 0 | 1.00 | 76 | 160 | 160 |

Every other case gave the same recall and rescored rows in both readers, in all three
builds. The clustered 50%, before and now:

| Build | Queries under 0.90 | Lowest | Recall@10 mean | Rows read | p95, now over before (two rounds) |
| --- | --- | --- | --- | --- | --- |
| Seed 1729, first | 37, 2 | 0.50, 0.80 | 0.944, 0.990 | 609, 3,755 | 1.56, 1.53 |
| Seed 1729, second | 40, 2 | 0.50, 0.70 | 0.933, 0.990 | 606, 3,753 | 1.69, 1.05 |
| Held-out 4242 | 40, 4 | 0.30, 0.80 | 0.929, 0.992 | 802, 4,043 | 0.74, 1.39 |

The p95 ratios are of a noisy host with other builds running: over the cases that run the
same code they moved between 0.3 and 2.3, so they show no more than a direction.

Every case holds a mean of 0.90 or more. At 10% and below the request reads
exactly what the exact request reads: the planner took the exact scan, which is
exact by construction. Only the 50% filters use the vector index. There the tail
under 0.90 came from the rescore pool, not from the probes: a query whose own cluster the
filter excludes has its nearest rows far away and at nearly equal distance, and the compressed
codes put them anywhere in the first thousand candidates. Those queries now rescore 1,200. The
data has sharp clusters; on data without them flat distances may be
common, and such queries pay for the deeper pool.

"Rows read" is a diagnosis, not a counter of the reader: the median of the
bytes the reader process read from files per request (`rchar` of
`/proc/<pid>/io`), over the 256 bytes of one stored vector. It counts the
stored vectors a request scored, a page at a time, so it overstates a small
read; the compressed codes of the index are cached in memory and are not in it.

Memory sizing must include private prepared readers as well as shared caches.
The preparation accounting allows each prepared reader 3 bytes per physical
Lance row and 1 KiB per data file for the admission it builds or holds. Its two
masks keep a roaring bitmap per fragment: measured, up to 2.7 bytes per row
(two rows of every three) and 405 to 724 bytes per fragment. For `R` rows, `F`
data files and concurrency `C`, the cold-generation allowance is
`32 MiB + (3 * R + 1024 * F) * (1 + C * (1 + reader_live))` bytes;
`reader_live` is 0 or 1. At 20,000 rows in one file, each prepared reader adds
61,024 bytes; the default `C = 8` needs 0.52 MiB of row state, or 0.99 MiB with
live embeddings, plus the 32 MiB base. At 1,000,000 physical rows in one file,
each prepared reader adds 3,001,024 bytes (2.86 MiB). Eight requests in
flight plus the template require 27,009,216 bytes (25.76 MiB) of row state;
with live embeddings, sixteen requests plus the template require 51,017,408
bytes (48.65 MiB), in addition to the 32 MiB base. A namespace of many small
data files costs more: 131,072 one-row files need 1.13 GiB for eight requests
and the template.

Native Lance sessions, vector roots, identity/policy artifacts and query-vector
caches are shared within the serving generation. Their memory is additional,
not eight copies. Warm preparation adds the bytes of the vector index files,
which opening the roots reads once, and per-thread scratch; a publication
handover reserves two warm claims and native cache capacity. Once the roots
are open the warm claim returns what it holds beyond them, but keeps 4 bytes
per physical row, up to 2 more for data files below 65,536 rows (at most 8 KiB
for every 65,536 rows of a larger one), 392 bytes per data file (8 more for
each 65,536 of its rows after the first) and 128 per vector segment, for the
partition table read when a generation first builds a partition map, if the
claim has that room. A generation without it serves the same answers and
reads the partitions for each subject instead. The claim itself, and so what
a reader needs to open a namespace, does not grow, but those bytes stay out
of the shared memory pool while the generation serves: the other namespaces
of an HTTP reader, and the next generation of a publication handover, have
that much less headroom.

Measured on 3,000,000 rows of 128 dimensions with eight workers (93.6 MiB of
vector index files, 447 MiB of all index files, 60 data files), the warm claim is 204 MiB and
the native caches 1,040 MiB. The vector roots hold 3.3 MiB, and opening and
walking them raised the resident set by 12 MiB (18 MiB with 60 unmerged
segments). The default budget opens the namespace, and 16 concurrent dense
clients peaked at 337 MiB of resident memory.

A `contains` or `phrase` condition claims memory for each of its full-text
scans, because Lance keeps every match until a scan ends. Each match carries a
vector of the frequencies of the query's terms, as the index analyzer cuts the
text, with each repeat counted. The vector's capacity is the next power of two
of the term count. A phrase also decodes the positions of each of its terms in
the row being matched. The claim is 16 MiB, plus 160 bytes and 10 per frequency
slot for each match the scan may hold. A phrase adds 5 bytes per term for each
position a row can hold: half the chunk profile's `max_unit_bytes`, 8,192 at the
default 16,384. That amount is counted once per index partition the scan
searches.

On a fully warm reader, overlapping requests can share one scan and its
memory claim for an identical `contains` condition on the same publication
and the same cached grant. Budget for separate scans when an earlier filter
narrows the input or the conditions differ. Each request keeps its own
deadline and final authorization check.

Measured on the heap of one scan:
- A match held 157 bytes and about 8 per frequency slot: 650 bytes at 33 to 64
  terms, 1,171 at 65.
- A position held 4.4 bytes.
- A phrase of 1,024 terms over one row of 8,192 terms held 35 MiB, and the
  claim is 56 MiB.

The limit starts at one match per row of the selection, plus one. A string or
a phrase matches a selected row once, so its scan holds at most that limit,
whatever the segments. An array attribute matches once per element. Each index
partition keeps up to the limit, so a segment holds the lesser of its
partitions times the limit and its elements. A scan that reaches the limit runs
again with four times the claim. Without room the request is answered `busy`.
For example, a `contains` of every row of 300,000 single-element array rows in
64 segments claims 65 MiB.

At 3,000,000 rows, one index segment and the default budget, a one-term
condition with no narrowing filter claims 502 MiB, so one such query runs at a
time. With HTTP API keys the pool is 128 MiB smaller, and such a query is
answered `busy` while a publication handover holds the next generation's claim.

The shared authorization cache has a separate 128 MiB allowance. Before
allocating the preparation pool, the reader also subtracts startup RSS and
the greater of 128 MiB and `dedup_max_bytes`.

Allow up to another 256 MiB outside `memory_max_bytes` for concurrent
[`aggregate` results](http-api.md#aggregate) across all namespaces. This
space is charged on demand in 4 KiB pages. The reader accounts for group
keys, accumulators and the strings they retain. HTTP reserves the exact
JSON length and releases the group space once encoding finishes. MCP
counts the structured result, its escaped text copy and room for the
JSON-RPC buffer to grow while encoding both copies. That allowance can
exceed the final message size. The transport holds its reservation until
send or disconnect. Neither the preparation pool nor `dedup_max_bytes`
contributes to this allowance.

This derivation is an accounting allowance, not an RSS measurement. Leave space
for active scans, embeddings, response buffers and allocator retention; measure
peak RSS with representative row counts, query concurrency and publication
handover. Increase the process/container limit with the reader budget, or lower
`concurrency` if requests exhaust the envelope. Eight is a fixed default because
I/O and provider waits overlap even on a two-core host; CPU count alone does not
predict concurrent client demand. Keep the documented 1–16 bound.


A separate idle sizing measurement on the preserved 20,000-document index
(20,020 physical rows) compared fresh processes at concurrency 1/8/8/1, with live
embeddings, two CPUs and the same frozen query vector. Each process had one
template plus 2 or 16 prepared workers. Median RSS was 102,830,080 / 108,007,424 /
107,204,608 / 102,801,408 bytes: the mean difference divided by fourteen extra
workers was about **342,162 bytes (0.33 MiB) per prepared reader**. This measures
idle incremental RSS on that index, including private metadata; it is not a peak
request or handover bound. It is a fixed cost per prepared reader, not one per
row: the 32 MiB base covers it for sixteen of them.
Raw RSS/PSS/private samples are retained under
`target/investigation/prepared-reader-cost/`.

### Full-text partitions

A full-text index is built as one or more partitions, and a query scores the
partitions with global statistics, so a document's score does not depend on
how many partitions the index has. Lance's default partition size is 2 GiB of
builder memory, so the index of a small or mid-sized corpus is one partition
and one query scores it on one thread. fyrr has no setting for this. Lance
reads two environment variables once per process, and fyrr leaves them alone:

- `LANCE_FTS_PARTITION_SIZE`, exported to the writer: MiB of builder memory
  per full-text worker at which a build closes a partition, and to which an
  index merge repacks (2048 by default). Every writer process that builds or
  merges needs the same value. A smaller size makes more partitions: roughly
  the builder memory divided by the size, up to about twice that plus one. It
  takes effect at the next full-text build or merge. The index holds one
  `part_*_tokens.lance` file per partition in its directory under `_indices`.
- `LANCE_FTS_SEARCH_CHUNK`, exported to the reader: partitions of an index
  segment scored one after another by one compute task. By default Lance takes 2
  to 16, fewer when few queries run. With `1`, every partition is its own task,
  and one query scores several at once.

What to expect:

- Partitions shorten one query on a host with idle cores. They do not raise
  throughput under load: the tasks of concurrent requests share the same
  compute threads (`LANCE_CPU_THREADS`, by default the CPU count minus a quarter
  of it, at most two), and each request adds some CPU for repeated per-partition
  work. A host with one CPU gains nothing: Lance's compute pool then has one thread.
- Each partition has its own token dictionary and document table, so the index
  grows with the partition count. An earlier measurement of a rebuild into
  four partitions (a smaller `LANCE_FTS_PARTITION_SIZE`) on another Lance
  version found about 11 % more index bytes; it has not been measured on this
  version. The reader's warm reservation scales with index bytes.

Maintenance merges an index whose files fit one step into one segment: 300 MB
with the default [`step_max_duration`](reader-writer.md), about 3,900,000 rows
of 24 words. A larger index is merged in tiers, so that it keeps about one
segment for each 300 MB, and at most about twice as many. Every segment has a
partition of its own, and a query scores all of them. A longer
`step_max_duration` merges them further in the next run. The bytes are the mean
of a row of the index: a step that merges segments of small writes can read up
to 2.4 times as many.

The statistics of BM25 (documents, their lengths and the documents of a term)
are those of all segments, so the number of segments changes no score. A
document that was updated or deleted counts until its segment is rewritten. A
run that merges one segment rewrites it; in tiers, a step rewrites each segment
that holds documents of fragments that are gone, also one that is full, if
reading it fits the whole time of a step (600 MB by default). A run of segments
of which few rows are left waits for these rewrites, since a merge reads its
files whole. The scores are so the ones of an index of one segment after a run;
writes after it count until the next one, as for a small index. Not so for a
segment larger than that: one built for a new attribute index or analyzer over
a large table, or one filled with rows longer than the mean. Its documents that
are gone count until it shares a run. Measured on 200,000 rows of 24
words, 200 queries of three words, limit 10: rewriting no full segment, after
20 % of the rows were updated as whole fragments to texts of other word
frequencies, the ten documents differ in 5 queries, the first one in 2, and the
scores by 0.7 % in the median and 3.9 % at most; with half of every full segment
gone, the ten differ in 14 and the first in 10. With the rewrites, documents,
order and scores are the same in all 200, in both cases. Without any
maintenance after the same updates, which is what a namespace serves until its
next run, the ten differ in 9 and 19 queries.
