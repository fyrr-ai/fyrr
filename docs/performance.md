# Search performance and memory

> **In short**
>
> - The defaults suit most deployments. Read on when searches are slow, miss documents or
>   use too much memory.
> - First [find where the time goes](#first-find-where-the-time-goes). Often it is not the
>   search itself.
> - Change one setting at a time, and [measure](#measure-a-change) before and after.
> - The `[reader]` settings can change at any time: edit the file and restart the reader.
>   Only the [vector index](tuning.md#namespace-vector-index) needs a new namespace.

## Find what you need

| You want to | Read |
| --- | --- |
| Know why a search is slow | [First find where the time goes](#first-find-where-the-time-goes) |
| Know which setting to change | [Find the setting to change](#find-the-setting-to-change) |
| Understand partitions, probes and recall | [How a vector search works](#how-a-vector-search-works) |
| Balance the speed and the recall of vector searches | [Tune vector search for a namespace](#tune-vector-search-for-a-namespace) |
| Tune searches of people who may read few documents | [Callers who read few rows](#callers-who-read-few-rows) |
| Give a reader the right amount of memory | [Size the memory of a reader](#size-the-memory-of-a-reader) |
| Let one text search use more CPU cores | [Full-text partitions](#full-text-partitions) |
| Prove that a change helped | [Measure a change](#measure-a-change) |
| Know the exact rules and the memory of each part | [In depth](#in-depth) |

## First find where the time goes

A search can be slow for reasons that no search setting changes. Look at these first:

| What you see | Where the time goes | What to do |
| --- | --- | --- |
| `cache` is `cold` in the [telemetry](mcp-tools.md#telemetry) of the search | The reader reads from object storage: after its start, after a new version, or because the files do not fit into its [mirror](reader-writer.md#the-local-mirror) | [Prewarm](http-api.md#prewarm) the namespace, or raise `reader.mirror_max_bytes` |
| The [average queue wait](operations.md#what-to-alert-on) grows | Requests wait for a free place | Raise [`reader.concurrency`](reader-writer.md#concurrency-and-memory), or add a reader |
| A new question is slow although its `cache` is not `cold`, and the same question again is fast | The embeddings service. The reader remembers the vectors of recent questions | Use a faster service, or one closer to the reader |
| Only searches with a filter are slow | The reader reads the whole column | Give the attribute an [index](tuning.md#namespaceattribute_indexes). See also [how filtered searches run](#dense-search-under-a-request-filter) |

For one query, [`"diagnostics": true`](http-search.md#executed-search-path) shows how the text
search and the vector search ran. It needs an API key with the roles `admin` and `read`.

## Find the setting to change

| Symptom | What to change | What it costs |
| --- | --- | --- |
| Vector searches miss relevant documents | Turn on [`cosine_routing`](#tune-vector-search-for-a-namespace), then raise `nprobes`, then `rescore_candidates` | Higher `nprobes` and `rescore_candidates`: slower searches and more reads |
| The same, with vectors of fewer than 128 dimensions | [`dense_rq_bits = 4`](tuning.md#namespace-vector-index) | A larger index, and a new namespace |
| People who may read few documents miss results | Raise [`probe_widening`](#callers-who-read-few-rows), up to `1` | Slower searches for these people |
| Searches are slow only for people who may read few documents | Lower [`probe_widening`](#callers-who-read-few-rows) | They can miss more results |
| Vector searches are slow for everybody | Lower [`nprobes`](#tune-vector-search-for-a-namespace) in small steps | More missed results |
| One text search is slow while CPU cores are idle | More [full-text partitions](#full-text-partitions) | A larger index and more CPU per search |
| The reader fails with `preparation_budget_impossible` | [Check the minimum for the published version](#check-the-budget-after-a-load) | More memory, or time for maintenance |
| Searches answer `busy` because memory is short | Raise [`memory_max_bytes`](#size-the-memory-of-a-reader), or lower [`concurrency`](reader-writer.md#reader) | Memory, or fewer searches at once |
| The reader process outgrows its container | Raise the limit of the container, or lower `concurrency` | Memory, or fewer searches at once |

## How a vector search works

These words appear in the settings and below:

- **Dense and lexical:** the vector search and the text search of a query.
- **Partition:** the vector index groups similar vectors into partitions. A search looks
  only into the nearest ones. Looking into one is a *probe*.
- **Segment:** an index consists of one or more segments. Each has partitions of its own.
- **Rescoring:** the index holds compressed vectors, so its distances are estimates. The
  reader takes the best estimates and computes their exact distance from the stored vectors.
- **Recall:** the share of the true best results that a search returns.
- **Warm:** the reader has copied the files of the current version to its local disk and
  opened the index.

## `[reader]` search and memory

These keys can change at any time. Restart the reader to apply them. Write byte sizes
[in quotes](configuration.md#durations-and-sizes).

| Key | Default | Meaning |
| --- | --- | --- |
| `nprobes` | `256`, or `192` by [automatic selection](#automatic-selection) | 1–65536: how many partitions to search in each segment, at least. The reader searches all of them if there are fewer. |
| `probe_widening` | `0.35` | 0–1: how much further to search for [callers who read few rows](#callers-who-read-few-rows). `1` searches the furthest. |
| `vector_search` | `{}` | The same choices for [one namespace](#tune-vector-search-for-a-namespace). |
| `memory_max_bytes` | `2304MiB` | Memory budget for caches, the preparation of versions, and requests. Must exceed both 128 MiB and `dedup_max_bytes`. |
| `dedup_max_bytes` | `128MiB` | What the whole process may use for [document deduplication](http-search.md#aggregate). At least 4 KiB, rounded down to whole 4 KiB pages. |

## Tune vector search for a namespace

```toml
[reader.vector_search.articles]
nprobes = 224
rescore_candidates = 96
cosine_routing = true
```

The table applies only to the namespace with exactly this name. The values are
illustrative. No index is built again.

- **`cosine_routing`** (default `false`) picks partitions by the angle between the query
  and the center of a partition, and not by squared Euclidean distance. **Try this first.**
  It needs `dense_metric = "cosine"`.
- **`nprobes`** (1–65536) replaces `reader.nprobes`. Without it, that value applies, or 256.
  A higher value can raise recall, latency and storage reads. It also applies to
  [named vectors](tuning.md#namespacevectors).
- **`rescore_candidates`** (76–1200) sets how many estimates to [rescore](#refinement) at
  first. A smaller value can miss relevant hits or change the order of hybrid results.

If `cosine_routing` improves recall, lower `nprobes` in small steps and measure again.
Test with real queries and with the rights of real callers before you roll a change out.

**Where they apply.** `cosine_routing` and `rescore_candidates` affect only
[warm](#how-a-vector-search-works) searches of the built-in vector without a filter,
including the vector part of a hybrid query. Exact searches and named vectors ignore both.

**A table turns off [automatic selection](#automatic-selection)**, even an empty one.

## Callers who read few rows

The documents that a caller may read can be spread over many partitions, and the nearest
partitions may hold only a few of them. The reader therefore skips partitions without a
readable row and searches further. `probe_widening` decides how much further:

| `probe_widening` | Effect |
| --- | --- |
| `0` | Can stop after `nprobes` partitions with readable rows |
| `0.35` (default) | Can stop after about 2.24 × `nprobes` for a caller who may read a tenth of the rows, and about 5 × `nprobes` for one who may read a hundredth |
| `1` | Never stops early. The search costs about `nprobes` ÷ the share that the caller may read, up to most of the index |

A lower value is faster, but the caller's nearest rows in the partitions after the stop are
not found. The setting has no effect on a search with a filter.
[When the search stops](#when-the-search-stops) has the exact rules.

**Without the index.** For a caller who may read at most 100,000 rows, a warm reader can
compare every vector that the caller may read. It does so for a single query when that is
estimated to cost less and the vectors are expected to fit into the cache. The first such
query can take longer, while the vectors are loaded from the local disk. Setting
`reader.nprobes`, or a table for the namespace, turns this off.

## Size the memory of a reader

Set `reader.memory_max_bytes` high enough to open the published version and still
have room for requests. The minimum depends on how the rows are split across files
and index segments. These examples each cover one namespace with 1,024 dimensions.

- **1 million rows.** Try the [default budget](#reader-search-and-memory). It opened
  [one fresh load](investigations/reader-cache-capacity.md#reproduce-the-comparison)
  with automatic maintenance on. After [other loads](https://github.com/fyrr-ai/fyrr/issues/2343),
  the default was too low until maintenance merged segments.
- **10 million rows.** The [calculated minimum for one index](https://github.com/fyrr-ai/fyrr/issues/2343)
  was about 4.6 times the [default budget](#reader-search-and-memory).
  [Check your own version](#check-the-budget-after-a-load). The
  [S3 trials](investigations/query-10m-s3.md#setup) used a much larger budget after
  maintenance. Their [peak RSS](investigations/query-10m-s3.md#readiness-and-peak-memory)
  was well below the estimate. The trials did not test how low the budget could go.

The budget limits **reservations**. The process can use more memory. Give the
container room above the budget.

- **Up to 256 MiB** for all namespaces together. They hold concurrent
  [`aggregate` results](http-search.md#aggregate), and up to half of them can go to
  [searches beyond eight](reader-writer.md#searches-beyond-eight).
- **Running scans, embeddings, response buffers** and freed memory that the allocator
  keeps. Measure the peak memory (RSS) with your row counts, your number of
  concurrent searches, and a switch to a new version.

If requests use up the budget, searches can return `busy`. Raise the budget together
with the container limit, or lower [`concurrency`](reader-writer.md#reader) (1–64).
The default is at least eight even on a two-core host, because requests also wait
for storage and providers.

What the budget has to hold:

| Part | Size |
| --- | --- |
| Fixed parts of the process | The memory in use at the start, and the greater of 128 MiB and `dedup_max_bytes` |
| Authorization cache of the configured namespace | 128 MiB |
| Authorization caches of all other open namespaces, with HTTP API keys | 128 MiB together |
| [Row state](#row-state-of-prepared-readers) of each open namespace | Grows with rows, data files and `concurrency` |
| [Vector index and caches](#the-open-index) of each served version | Grows with the index. Shared by all requests |
| [`contains` and `phrase`](#memory-of-contains-and-phrase) | At least 16 MiB for each scan while it runs |
| [Lists of vectors](#lists-of-vectors-in-memory) | Grows with the longest list |

### Check the budget after a load

Run [`fyrr reader check`](cli.md#check-and-prewarm-a-reader) with the reader's settings.
If the published version opens, the output includes `minimum_memory_bytes`.

Below the minimum, a new reader exits with `preparation_budget_impossible` before it
can serve. Compare `minimum_bytes` in the log with `budget_bytes`, the configured budget.
Raise `reader.memory_max_bytes` to at least the logged minimum and check again.
If you can wait, retry the check after
[maintenance](reader-writer.md#what-a-maintenance-step-does) merges segments. The
minimum can fall even when the row count stays the same.

Once the version opens, `fyrr reader prewarm` can fill the local mirror. For a running
HTTP reader, ask [`GET /readyz`](operations.md#is-the-reader-healthy). It can answer
`200` and serve searches while `warm_ready` is still `false`.

### What a smaller cache costs

The [one-million-row experiment](investigations/reader-cache-capacity.md#what-changed)
kept the reader budget and reservation fixed. With a full mirror and a quarter of the
usual cache capacity, peak RSS fell. Vector and hybrid searches each handled
[less than a fifth as many queries per second](investigations/reader-cache-capacity.md#compare-within-each-block)
with 16 clients in every run. Text throughput varied. The experiment did not test lowering
`reader.memory_max_bytes`.

## Full-text partitions

A text index is divided into partitions too. They have nothing to do with those of the vector
index: a search scores all of them, each on one thread. An index of a small or medium corpus
has a single partition. More partitions can make **one search faster on a host with idle
cores**. They never change a score.

fyrr has no setting for this. Lance, the storage engine, reads two environment variables
when the process starts:

| Variable | Set it for | Meaning |
| --- | --- | --- |
| `LANCE_FTS_PARTITION_SIZE` | Every writer, with the same value | MiB of builder memory per worker at which a partition is closed, 2048 by default. A smaller value gives more partitions. |
| `LANCE_FTS_SEARCH_CHUNK` | The reader | How many partitions of a segment one task scores one after another. The default is 2 to 16, and fewer when few queries run. `1` gives each partition a task. |

- **When it applies:** a new partition size takes effect at the next build or merge of a
  text index. The index directory under `_indices` has one `part_*_tokens.lance` file per
  partition.
- **No gain under load.** Concurrent searches share the same compute threads, and each
  partition adds some CPU work. `LANCE_CPU_THREADS` sets their number. By default it is the
  number of CPUs, less one on 4 to 7 CPUs and less two on 8 or more.
- **No gain on one CPU,** which has one compute thread.
- **A larger index,** and more memory to open it. By how much is not measured.

## Measure a change

**Recall on your data.** Ask the [recall endpoint](http-search.md#recall). It compares the
vector index with an exact search over the rows that the key may read. Send a `filter` to
measure filtered searches.

The scripts below need a checkout, Python 3 and a full build at `target/release/fyrr`. They
start their own writer and reader on local storage and do not touch your data.

### Recall under a filter

```sh
scripts/bench-filtered-recall --binary target/release/fyrr
```

The script writes 100,000 rows of 128-dimension vectors (`f16`, `cosine`) in 200 clusters.
It searches with the default `nprobes` and `limit` 10, under filters that keep the rows at
100%, 50%, 10%, 1% and 0.1% of the rows. It reports the share of the exact answer that the
normal search returns (recall@10).

- `spread` filters keep an even sample of every cluster.
- `clustered` filters keep whole clusters, so the rows sit in a few partitions.
- "Rows read" is the bytes that the reader read from files, divided by the size of one
  stored vector. It leaves out the compressed vectors, which are in memory.

## In depth

The exact rules behind the settings above. Read them to explain a missing hit or to calculate
the memory of a large namespace.

### Automatic selection

Without `reader.nprobes` and without a table for the namespace, the reader chooses for
itself. It normally starts at 256 partitions. For some searches it orders partitions by
angle, and starts at 192 when the nearest eight centers are clearly separated from the
128th. This trades some recall on single queries for less work.

It does so only when all of these hold:

- The search is by vector alone for up to ten hits, or it is a hybrid search for fewer than
  75 hits on a warm reader.
- It has no filter, `boosts`, `caps` or reranker, and it is not exact.
- The caller may read every row.
- The namespace has a single source, one record per document, `dense_metric = "cosine"` and
  `dense_rq_bits = 1`.
- Every row is indexed, and all segments share one model with more than 256 partitions.

To turn it off, set `reader.nprobes = 256`.

### Refinement

The estimates of the index are not exact, so the reader rescores more rows than it returns.
A vector search has up to 75 *candidates*, the rows that can reach the answer:

| Search | Rows rescored at first |
| --- | --- |
| Built-in vector with `dense_rq_bits = 1`, the default | 300 to 1,200: the square root of the rows that the search is expected to look at |
| More bits, or a named vector | 300: four times the 75 candidates |
| With a filter | Up to [1,200](#dense-search-under-a-request-filter) |
| With `rescore_candidates`, for the built-in vector without a filter | That number. Ties and rows that are not indexed yet can add more |
| `exact: true` | Every selected row, without the index. Above 100,000 rows the request fails with `invalid_argument`, so narrow the filter. |

For example, a search that looks at 250,000 rows rescores 500 of them.

A hybrid query with [`"rrf"`](tuning.md#namespaceretrieval) can have only 50 candidates. The
numbers are then 200 to 800, and 200 with more bits.

**Fewer rows for simple searches.** The reader can rescore fewer rows when all of these
hold: `dense_rq_bits = 1`, `dense_metric = "cosine"`, no filter, the caller may read every
row, and all rows are indexed. It then takes a minimum, and every further row whose
estimate is close to that of the last row that counts:

| Search | Minimum | Further rows |
| --- | --- | --- |
| All 75 candidates | 300 | Close to the 75th |
| By vector alone, up to ten hits | 76, or 40 with [automatic selection](#automatic-selection) | Close to the tenth, up to 600 rows in all |
| Hybrid, fewer than 75 hits, with automatic selection | 300, or 200 for `"rrf"` with a `limit` of at most 50 | Only rows that tie with the last one |

- *Close* means at most `4 / sqrt(dimensions)` farther. At 1,024 dimensions the margin is
  12.5%.
- The search for up to ten hits needs a single source, one record per document and no
  `boosts`, `caps` or reranker. More than 600 rows are possible when they tie.
- For `"rrf"`, the minimum is four times `max(limit, 50)`, at most 300. It needs one record
  per document and no `boosts` or `caps`.
- Setting `rescore_candidates` turns these reductions off. The
  [recall](http-search.md#recall) report always asks for all 75 candidates.

**What you can observe.** The index can underestimate a row, and then the search misses it.
An approximate hybrid page can therefore change once the reader is warm. An approximate top
ten can differ from the first ten hits of a larger request.

### When the search stops

An example with the defaults (`nprobes` 256, `probe_widening` 0.35) and a caller who may
read a tenth of the rows. In each segment, the reader goes from the nearest partition
outward and counts only partitions that hold a readable row:

1. **It always searches 256 partitions**, or all of them if there are fewer.
2. **It can stop after 574 partitions**, once they hold as many readable rows as it wants to
   [rescore](#refinement), or all that the caller has in the segment. The number is
   `nprobes` × (1 ÷ *share*)^`probe_widening`, rounded up.
3. **It stops in any case** once it has seen as many readable rows as 256 average partitions
   hold rows in all. With evenly spread rows that takes about 2,560 partitions.

The second rule does not apply with `probe_widening = 1`.

**Deleted rows count as rows that the caller may not read,** until maintenance removes them.
So do the rows of a retired source until it is purged. They make searches longer for
everybody. When 30% of the rows are deleted, a caller who may read every document needs
about 366 partitions instead of 256, or 291 with the early stop.

**Ties.** When all rows at the cutoff tie, the reader normally doubles the rows to rescore
and searches again, up to sixteen times the candidates. After an early stop it does not. It
then chooses among the tied rows by document key, and counts the tie in
`dense_tie_bound_hits` of its telemetry.

### Dense search under a request filter

A search with `sources`, `authors`, `updated_after` or another filter ranks only the rows
that pass the filter and the caller's permissions. Other rows are never scored. The reader
takes the path that is estimated to read fewer bytes:

| Path | What it reads | Result |
| --- | --- | --- |
| **Exact scan** | The stored vector of every selected row. The cost grows with the selection | The true best rows |
| **Vector index** | The compressed vectors of the searched partitions, and the stored vectors of the rows it rescores | Approximate |

- **Up to 300 selected rows** are always scanned exactly, or up to 200 for a hybrid query
  with `"rrf"` and 50 [candidates](#refinement).
- **More rows** go to the cheaper path. Higher `dense_rq_bits` make the index larger, so
  more searches stay with the exact scan.
- **Too few results from the index** make the reader answer with the exact scan.

The index searches the nearest partitions until they are expected to hold as many selected
rows as `nprobes` average partitions hold rows. The estimate assumes that the selected rows
are spread like all rows that the caller may read.

**When a filter removes the nearest rows,** the rows left can all be about equally far from
the query, and one-bit vectors cannot order them. The reader then rescores up to 1,200 rows
instead of 300. A single query makes no reservation of its own for these vectors, which take
37.5 MiB at 8,192 dimensions of `f32`.

The effect of filters on recall has not been measured. To
[measure it](#measure-a-change) on your data, send a `filter` to the recall endpoint.

### Merging of text indexes

Small writes add [segments](#how-a-vector-search-works), and a search scores all of them.
Maintenance merges them:

- **An index that fits one step** becomes one segment. That is 300 MB with the default
  [`step_max_duration`](reader-writer.md#what-a-maintenance-step-does), or about 3,900,000
  rows of 24 words.
- **A larger index** keeps about one segment for each 300 MB, and at most about twice as
  many. A longer `step_max_duration` merges them further in the next run.

These sizes are estimates. A step that merges segments of small writes can read up to 2.4
times as many bytes.

### Scores after updates and deletions

BM25 scores depend on how many documents exist, how long they are and how many hold a term.
These counts cover all segments, so the number of segments changes no score.

A document that you updated or deleted is never returned, but it still counts until
maintenance rewrites its segment. After a run, the scores are those of a clean index.

The exception is a segment that takes more than a whole step to read (600 MB by default).
You can get one from a new attribute index or analyzer over a large table. Its deleted
documents count until it is merged with others. The effect on scores is not
measured.

### Row state of prepared readers

Each request that runs at the same time uses a *prepared reader* of its own. For each of
them the budget counts 3 bytes per physical row and 1 KiB per data file. Physical rows
include deleted ones that maintenance has not removed yet. With the default of eight
requests, this comes on top of 32 MiB per namespace:

| Namespace | One prepared reader | In all | In all, with live embeddings |
| --- | --- | --- | --- |
| 20,000 rows in one file | 0.06 MiB | 0.52 MiB | 0.99 MiB |
| 1,000,000 rows in one file | 2.86 MiB | 25.76 MiB | 48.65 MiB |
| 131,072 files of one row each | 128.38 MiB | 1.13 GiB | 2.13 GiB |

So many small files cost far more than many rows.

For other numbers, take `R` rows, `F` data files and concurrency `C`. A namespace needs

`32 MiB + (3 * R + 1024 * F) * (1 + C * (1 + reader_live))` bytes.

`reader_live` is 1 with `embedding.reader_live = true`, else 0. `C` is 8 without
`reader.concurrency`. These are reservations. The idle memory of a prepared reader is not
measured.

**Searches beyond eight.** Without `reader.concurrency`,
[more than eight searches](reader-writer.md#searches-beyond-eight) can run at once if the
process has the CPU threads. Each claims 4 MiB, 1,200 stored vectors and the row state of
one prepared reader until it is done. At 1,000,000 rows of 1,024 `f16` dimensions that is
9.2 MiB. The 128 MiB that they may take from the `aggregate` memory then hold 13 of them.

### The open index

All requests of a version share its caches, its open vector index and its policy and
identity. The cache minimum grows with the size of **all** index files. To open a
version, the reader also counts [row state](#row-state-of-prepared-readers), the size
of the vector index files and working memory per vector segment per compute thread.
It budgets for two such openings so it can switch versions.

Once the index is open, the reader returns most of the reservation. It keeps a table that
speeds up the first search of each caller. The table takes:

- 4 bytes per physical row, and up to 2 more in data files below 65,536 rows (at most 8 KiB
  for every 65,536 rows of a larger one),
- 392 bytes per data file, and 8 more for each 65,536 of its rows after the first,
- 128 bytes per vector segment.

Without room for the table, only the first search of each caller takes longer.

### Memory of `contains` and `phrase`

A [`contains` or `phrase`](http-search.md#matching-tokens) condition reserves memory for
each text scan, because every match is kept until the scan ends. Without room, the request
answers `busy`. A narrow filter in the same request makes the reservation smaller.

| Condition | Memory reserved |
| --- | --- |
| `contains` with one term over 3,000,000 rows in one segment, no other filter | 502 MiB |
| `phrase` of 1,024 terms over one row in one index partition | 56 MiB |

With HTTP API keys, the memory left for these scans is 128 MiB smaller.

The claim is 16 MiB, plus 160 bytes and 10 per frequency slot for each match the scan may
hold.

- **Frequency slots:** the number of terms in the condition, repeats included, rounded up to
  a power of two.
- **Matches:** one per selected row, plus one. An array matches once per element, so each
  index partition reserves that many again, up to the elements of its segment. A scan of an
  array that needs more runs again with four times the claim.
- **Phrases:** 5 bytes more per term for each position a row can hold, once per index
  partition. A row holds at most 16,384 bytes of text and so at most 8,192 positions.

What a scan really uses is not measured. On a warm reader, overlapping requests can share
one scan and its claim. They need the same `contains` condition, version and rights, and no
earlier filter that narrows the rows.

### Lists of vectors in memory

A request with `queries` or `sub_queries` reserves memory for each query that uses vectors:
the 1,200 rows it may rescore, at 8 bytes per number. On a
[`multi`](tuning.md#lists-of-vectors) vector, each row counts with the longest list that a
row has ever held.

For example, with 128 dimensions and a longest list of 128 vectors, each query reserves
150 MiB, and four queries 600 MiB. In a small namespace it is less, because fyrr never
counts more vectors than its data files can hold. If the longest list is not known, it
counts as many as they can hold.

A scan without the index (a filter, `exact`, or rows not indexed yet) also reserves what it
holds at once: batches of about 1 MiB of vectors, one for each compute thread and one more,
and up to 2,400 best rows. When the memory does not fit, the request answers `busy`.

### Memory of `aggregate`

The [256 MiB](#size-the-memory-of-a-reader) hold the group keys, the running values and
their strings, charged in 4 KiB pages as they are needed. HTTP also reserves the exact
length of the JSON answer. MCP counts the text copy of the result too, which can exceed
the size of the final message. The memory is held until the answer is sent or the client
disconnects.

### Allocator tuning (jemalloc)

Linux glibc builds of fyrr, including the release binaries and container images, use the
jemalloc allocator. You can override its options for a process with the environment
variable `_RJEM_MALLOC_CONF`. The defaults are:

| Process | Options |
| --- | --- |
| Reader and writer | `narenas:4,dirty_decay_ms:1000,muzzy_decay_ms:0`, with `background_thread:false` |
| Worker processes of the writer | `narenas:4,dirty_decay_ms:0,muzzy_decay_ms:0,retain:false` |

- You cannot turn `background_thread` on. Without it, freed memory goes back to the system
  at the next allocations, so an idle process can keep it.
- Workers replace `_RJEM_MALLOC_CONF` with the options above, so your value does not reach
  them. They return freed memory at once, to stay within their memory limit
  (`RLIMIT_DATA`).

### Reader startup and query embedding

This benchmark shows how fast a reader becomes ready and warm, and how much a slow
embedding provider adds. It has the same needs as the scripts under [Measure a
change](#measure-a-change), and NumPy. The second command delays the provider by 50
milliseconds.

```sh
scripts/bench-scale --reader-caches 3 --queries 24 > baseline.json
scripts/bench-scale --reader-caches 3 --queries 24 --provider-delay 50 > delayed.json
jq '.reader_caches.cases' delayed.json
```

The script writes 1,000 rows. Three times, it starts a reader with an empty local copy
(`empty`), waits until it is warm, and restarts it on the filled copy (`restart`).

| Case suffix | Time measured |
| --- | --- |
| `_ready` | From launch to the first `200` of `/readyz` |
| `_first` | The first text query after that. `since_start` counts from launch |
| `_warm_ready` | From launch to the first `warm_ready: true` |

These times overlap, and a small reader may already be warm when it is ready.
The driver sleeps 5 ms between probes.

After each restart, the script sends 24 new texts, one client at a time. Each text is sent
three times: `unseen`, then the same again as `repeat`, then `supplied` with the vector that
the provider returned. That gives 72 samples per case.

| Field | Meaning |
| --- | --- |
| `n`, `errors` | Successful samples, and whether the case failed. `errors` is not an error rate |
| `p50_ms`, `p95_ms` | Latency until the body is read, without the time to connect |
| `storage` | Sums of the counters of `/metrics`. For reads per query, divide `object_store_requests_total` by `n` |
| `provider_calls` | Embedding calls. Expect one for each first or unseen text, and none for the others |
| `provider` | The time of these calls. Do not subtract it from the latency, because embedding and search can overlap |

Storage counters can include background work such as warming. Use only runs without an error:
the script stops at the first one and writes a partial report.
