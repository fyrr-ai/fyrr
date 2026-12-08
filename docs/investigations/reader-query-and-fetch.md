# Reader query and document fetch costs

The reader sends only text sub-queries whose filters admit rows to the embedding provider. Overlapping requests share in-flight embeddings. If a provider rejects a batch containing another caller’s text, the reader can request the affected subset once within the caller’s deadline. Independent successful vectors remain available. A zero reranker weight skips the reranker. Ranking reads boost and cap columns in one Lance take. Fetch can read several small documents together and count stored UTF-8 bytes before it loads the next page of text.

## Workloads

The baseline is `0d8d0a21`. Both executables use the shipping Cargo release profile with fat LTO and one codegen unit. HTTP timings include reading the response body and exclude opening the loopback connection. Both readers used the same four performance cores on a Core i9-12900H. Medians use all measured requests. The 95th percentile uses nearest rank.

- The query fixture has 400 rows, 128 vector dimensions, a numeric boost and a category cap. Each group of four concurrent requests asks for the same uncached text. A local HTTP embedding provider waits 350 ms per call.
- The connector fixture contains four dated documents and a 512 KiB document in 32 records. A complete traversal must reconstruct the original multilingual UTF-8 text across eight 64 KiB pages. The local HTTP reranker waits 200 ms per call. Hits with zero weight must match those with reranking disabled.
- The full-text profile uses the `scripts/bench-scale` corpus with 3,000,000 rows, 128 dimensions, four final fragments and one segment per index. Each principal gets a fresh reader, an empty mirror and an 8 GiB reader memory limit.

## Release HTTP latency

Entries show the median and 95th percentile in milliseconds. Each arm ran twice on the same host in before, after, after, before order.

| Workload | Samples per revision | Before p50 / p95 | After p50 / p95 |
| --- | ---: | ---: | ---: |
| Sub-query with no matching rows | 16 | 351.71 / 351.99 | 0.61 / 0.99 |
| Concurrent requests for the same embedding | 24 | 353.44 / 353.81 | 353.58 / 356.77 |
| Query with zero rerank weight | 40 | 206.38 / 208.74 | 5.30 / 7.13 |
| Query with an attribute boost and a category cap | 80 | 1.13 / 1.23 | 1.12 / 2.43 |
| Fetch one document | 80 | 1.39 / 1.49 | 1.35 / 1.47 |
| Fetch three documents | 80 | 1.74 / 1.85 | 1.56 / 1.69 |
| Fetch five documents | 80 | 1.94 / 2.07 | 1.55 / 1.65 |
| Fetch all eight pages of the 512 KiB document | 48 | 40.38 / 63.92 | 43.91 / 50.54 |

The boost-and-cap query and the large fetch varied across runs. Repeating in reverse order gave 2.86 / 4.94 ms before and 2.38 / 4.30 ms after for 800 boost-and-cap queries per revision. For 160 full document traversals per revision, it gave 41.49 / 54.11 ms before and 33.85 / 65.83 ms after.

To reduce sensitivity to changes in host load, two warm readers opened the same publication, each with its own mirror. Each pair issued one request to each reader and alternated which reader went first. All ranking hits and all document bytes matched.

| Interleaved workload | Pairs | Before p50 / p95, ms | After p50 / p95, ms |
| --- | ---: | ---: | ---: |
| Combined boost and cap | 800 | 1.15 / 1.43 | 1.10 / 1.37 |
| Complete 512 KiB traversal | 240 | 24.74 / 29.67 | 24.02 / 29.23 |

The paired fetch median fell by about 3%. The counts below show a larger decrease in the number of records passed to Lance for text hydration. The benchmark gives little evidence of a large latency improvement on a warm mirror. For concurrent embeddings, the clients still wait for one provider response while the provider processes 75% fewer inputs.

## Full-text plans at three million rows

Each cell shows p50 / p95 HTTP latency in milliseconds on 40 queries after a warm-up. CPU time is the change in process CPU usage over the same request. The 10 percent principal can read every tenth row.

| Revision | Flat threshold | All rows | Every tenth row | Every tenth row, CPU |
| --- | ---: | ---: | ---: | ---: |
| Before | 5% | 44.4 / 161.0 | 34.1 / 84.7 | 100.0 / 230.0 |
| Before | 10% | 23.7 / 40.3 | 143.9 / 184.4 | 195.0 / 490.0 |
| After | 5% | 40.4 / 83.4 | 44.9 / 80.8 | 80.0 / 170.0 |
| After | 10% | 39.7 / 66.7 | 173.9 / 265.9 | 235.0 / 560.0 |

The ordered hits matched for both principals on all 41 requests, including warm-up, across both thresholds and both revisions.

## S3 object requests

The proxy counted the physical HTTP methods separately from the reader's telemetry. Each traversal fetched all 512 KiB.

| Mirror and traversal | Before | After |
| --- | ---: | ---: |
| Warm mirror, first traversal | 0 | 0 |
| Warm mirror, 24 more traversals combined | 0 | 0 |
| No mirror, first traversal | 56 GET | 56 GET |
| No mirror, three more traversals | 39 GET / 39 GET / 39 GET | 39 GET / 39 GET / 39 GET |

## Work avoided and correctness

| Observation | Before | After |
| --- | ---: | ---: |
| Embedding inputs for 16 sub-queries with an empty filter | 16 | 0 |
| Embedding inputs for six groups of four concurrent requests | 24 | 6 |
| Reranker calls for 40 queries with zero weight | 40 | 0 |
| Native column reads for the combined boost and cap | 2 | 1 |
| Native payload reads for three short documents with two records each | 3 | 1 |
| Record IDs passed to native payload reads across the 512 KiB traversal | 144 | 32 |

A native-read trace counted 32, 28, 24, 20, 16, 12, 8 and 4 records in the baseline's eight payload reads. The changed reader fetched four on each page. The trace ran in a separate build. Publications missing the stored byte length and cursors partway through a Unicode record can still fetch extra text. The S3 counts above show the effect of this change on physical requests for this fixture.

A vector-only `order=updated_at` query returned four dated documents oldest first on the baseline and newest first after the change. With 150 identical vectors, the `/recall` endpoint's `recall_at_10` rose from 0.30 to 1.00. The integration test exercises ties beyond the 75-row reference window. A separate mixed-distance test requires credit for strictly closer rows. `recall_at_75` continues to measure exact record-ID overlap and was 0.333 on this fixture.

Both revisions use the 5% Lance flat-search threshold by default. On the baseline alone, the restricted principal's median falls from 143.9 ms with the former 10% threshold to 34.1 ms with the current default. This full-text plan improvement predates the reader changes. All ordered hits matched across plans and binaries.

## Mixed sub-queries and overlapping provider failures

Two HTTP readers opened the same 400-row, 128-dimensional publication with separate mirrors. Each request combined a supplied vector and a text whose filter matched no rows. The readers alternated which went first. Each table cell gives p50 / p95 in milliseconds from 32 pairs after warm-up. The local provider waited 150 ms on success and immediately returned HTTP 422 on refusal. The baseline was `e5a050b5`.

| Empty text arm | Provider | Before (ms) | After (ms) | Provider inputs before / after |
| --- | --- | ---: | ---: | ---: |
| Last | Available | 164.24 / 195.76 | 10.06 / 24.34 | 32 / 0 |
| First | Available | 9.45 / 31.76 | 9.22 / 31.33 | 0 / 0 |
| Last | Refusing | 10.69 / 28.04 | 8.97 / 39.43 | 32 / 0 |
| First | Refusing | 9.29 / 21.33 | 9.75 / 35.36 | 0 / 0 |

All 256 measured answers returned the same three documents in order. With the empty arm last, the baseline reported dense degradation whenever the provider refused. The corrected reader reported none. Most of the latency saving came from eliminating the 150 ms provider wait. The refusal cases had higher p95 latency in this run.

A separate provider rejected batches containing `amber` and accepted `jade` and `indigo`. The requests overlapped on `jade`. The baseline discarded both hits of the healthy request when the other batch failed. The corrected reader kept the independent `indigo` result, asked once for `jade`, and returned both hits. A repeat sent zero provider inputs. With the provider accepting both batches, each version sent three distinct inputs and returned the same hits.

## Regression checks

The baseline failed the regression cases for query ordering, tied recall, empty sub-queries, overlapping live embeddings, zero-weight reranking and bounded native reads. The patched reader passed them. The lookup and ranking scenarios in `scripts/diff-vs-main.d/http-query.toml` exercise the HTTP reader with allowed and denied documents. The patch applied to `cca2a493c1` produced identical scenario results and request counts against that revision on local storage and RustFS. The additional local stage and authorization scenarios and the RustFS authorization scenario also matched.
