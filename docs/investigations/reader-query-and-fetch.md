# Reader query and document fetch costs

The reader sends only text sub-queries whose filters admit rows to the embedding provider. Overlapping requests share in-flight embeddings. If a provider rejects a batch containing another caller’s text, the reader can request the affected subset once within the caller’s deadline. Independent successful vectors remain available. A zero reranker weight skips the reranker. Ranking reads boost and cap columns in one Lance take. Fetch can read several small documents together and count stored UTF-8 bytes before it loads the next page of text.

## Workloads

The baseline is `0d8d0a21`. Both executables use the shipping Cargo release profile with fat LTO and one codegen unit. HTTP timings include reading the response body and exclude opening the loopback connection. Medians use all measured requests. The 95th percentile uses nearest rank.

- The query fixture has 400 rows, 128 vector dimensions, a numeric boost and a category cap. Each group of four concurrent requests asks for the same uncached text. A local HTTP embedding provider waits 350 ms per call.
- The connector fixture contains four dated documents and a 512 KiB document in 32 records. A complete traversal must reconstruct the original multilingual UTF-8 text across eight 64 KiB pages. The local HTTP reranker waits 200 ms per call. Hits with zero weight must match those with reranking disabled.
- The full-text profile uses the `scripts/bench-scale` corpus with 3,000,000 rows, 128 dimensions, four final fragments and one segment per index. Each principal gets a fresh reader, an empty mirror and an 8 GiB reader memory limit.

## Release HTTP latency

Not yet measured: the before/after runs of these workloads committed no results file, so this page gives no latencies. Run each arm twice on the same host in before, after, after, before order. To reduce sensitivity to host load, also open the same publication in two warm readers, each with its own mirror, issue one request to each reader per pair and alternate which reader goes first; all ranking hits and all document bytes must match.

## Full-text plans at three million rows

Measure p50 / p95 HTTP latency and the change in process CPU usage per request, after a warm-up, for a principal that reads all rows and one that can read every tenth row, under the 5% and the former 10% Lance flat-search threshold. Not yet measured: the earlier run committed no results file. The ordered hits must match for both principals, across both thresholds and both revisions.

Both revisions use the 5% Lance flat-search threshold by default (`LANCE_FLAT_SEARCH_PERCENT_THRESHOLD`, set by `fyrr` when unset). The full-text plan change predates the reader changes on this page.

## S3 object requests

A proxy counts the physical HTTP methods separately from the reader's telemetry, with a warm mirror and with none, over full traversals of the 512 KiB document. Not yet measured with a committed results file.

## Work avoided and correctness

The changes remove work rather than speed up the same work:

- a sub-query whose filter admits no rows sends no embedding input;
- concurrent requests for the same uncached text share one provider input;
- a query with zero rerank weight makes no reranker call;
- the combined boost and cap read their columns in one native read;
- three short documents' payloads are read in one native read;
- a traversal of a large document passes only each page's records to Lance for text hydration, where the baseline passed every remaining record on each page.

The counts of a run are not yet measured with a committed results file. Publications missing the stored byte length and cursors partway through a Unicode record can still fetch extra text.

A vector-only `order=updated_at` query returned four dated documents oldest first on the baseline and newest first after the change. With 150 identical vectors, the `/recall` endpoint's `recall_at_10` now gives credit for tied rows; the integration test exercises ties beyond the 75-row reference window. A separate mixed-distance test requires credit for strictly closer rows. `recall_at_75` continues to measure exact record-ID overlap.

## Mixed sub-queries and overlapping provider failures

Two HTTP readers open the same 400-row, 128-dimensional publication with separate mirrors. Each request combines a supplied vector and a text whose filter matches no rows, with the empty text arm first or last. The readers alternate which goes first. The local provider waits 150 ms on success and immediately returns HTTP 422 on refusal. The baseline was `e5a050b5`. Latencies are not yet measured with a committed results file.

All answers returned the same three documents in order. With the empty arm last, the baseline sent the empty arm's text to the provider and reported dense degradation whenever the provider refused. The corrected reader sends no input for it and reports none.

A separate provider rejected batches containing `amber` and accepted `jade` and `indigo`. The requests overlapped on `jade`. The baseline discarded both hits of the healthy request when the other batch failed. The corrected reader kept the independent `indigo` result, asked once for `jade`, and returned both hits. A repeat sent no provider inputs. With the provider accepting both batches, both versions sent the same distinct inputs and returned the same hits.

## Regression checks

The baseline failed the regression cases for query ordering, tied recall, empty sub-queries, overlapping live embeddings, zero-weight reranking and bounded native reads. The patched reader passed them. The lookup and ranking scenarios in `scripts/diff-vs-main.d/http-query.toml` exercise the HTTP reader with allowed and denied documents. The patch applied to `cca2a493c1` produced identical scenario results and request counts against that revision on local storage and RustFS. The additional local stage and authorization scenarios and the RustFS authorization scenario also matched.
