# Retrieval regression fixture

Run from the repository root with a full binary and Python 3.11 or newer.

```sh
scripts/eval-retrieval --binary target/release/fyrr > target/first.json
scripts/eval-retrieval --binary target/release/fyrr > target/second.json
cmp target/first.json target/second.json
```

Each run publishes 825 rows in one HTTP write to fresh local storage, stops
the writer and checks the same publication ID on every strong read. All
64-dimensional vectors come from the script. It needs no model account and
does no background sampling. The JSON omits timings and random publication IDs.

## Judged questions

Ann and Ben each ask the same eight questions in lexical, vector and default
hybrid mode. Both dense runs supply the same vector alongside the text. Each
answerable case has one relevant document. The report gives scores by reader (`readers`),
by question (`slices`) and overall. The denominator `n` counts answerable
reader-question pairs, eight for Ann and seven for Ben. Recall@10 counts ranks 1–10,
nDCG@10 averages `1/log2(rank+1)` with zero for misses, and passage success
requires the judged text in the returned window. Each hit's excerpt is fetched
with its record, revision and codepoint offsets. Both responses must agree
with the fixture text and its independently computed record revision.

`scripts/eval-retrieval` asserts each case's rank and passage result per mode
(`CASES`) and fails the run on any difference, so these totals follow from the
fixture rather than from a measurement:

| Mode | Documents | nDCG@10 | Passage and revision |
| --- | ---: | ---: | ---: |
| Lexical | 7/15 | 0.4667 | 5/15 |
| Vector | 15/15 | 0.9016 | 13/15 |
| Hybrid | 15/15 | 0.9508 | 13/15 |

- The default analyzer finds only the 39-byte ASCII token. The 40-character
  SHA-1, 64 digits and twenty `ř` (40 UTF-8 bytes) all miss lexically. Hybrid
  finds all four. Each identifier has its own slice.
- The train fare paraphrase ranks behind a timetable.
- Solstice occurs only in the indexed title. For this question alone, lexical
  and hybrid queries explicitly set `query_attributes` to `[{"attribute":"title"}]`.
- Orchid finds the right document but its 80-character excerpt misses the
  shipping date. If the excerpt improves, review this expected miss.
- Only Ann can read Cobalt. Ben's question has no accessible answer and is
  counted separately; the report gives the number of hits Ben's vector and
  hybrid queries return. Unrelated hits are allowed. A denied hit in either
  evaluation or a nonempty direct fetch of Cobalt by Ben fails the run.

## Held-out vectors

Two queries (seed 1994) run under each key with four section filters. Each
default vector search is paired with an exhaustive `exact: true` search under
the same grant and filter. The extra eleventh neighbor detects cutoff ties.
The wide section holds 800 generated vectors (seed 1729), 700 visible to Ben.

The HTTP query has no ANN flag. This fixture uses the filtered path in
[dense.rs](../../crates/fyrr-reader/src/search/dense.rs). With at most
1,200 eligible rows the warm scan fetches them all. The four-bit index
rescores 300 (75 × 4). Only a strict subset of exactly 300 with no unindexed
rows and a full exact control qualifies as ANN. A changed plan fails the
check and suppresses the score. The overlap of the four wide searches is
reported, not asserted; it is not yet measured with a committed results file.
The eight exact fallbacks include four deliberate cutoff ties.
Four empty references also stay outside the score. ANN recall divides the
sum of overlaps by the sum of expected counts, `min(10, eligible)` per
query. A missing neighbor counts as a miss. Errors, short lists and zero
overlaps are reported separately and fail the run.

Use `scripts/bench-filtered-recall` and `scripts/bench-scale` for larger
measurements. These synthetic judgments check behavior and say nothing
about model quality or latency.
