# Retrieval regression fixture

The `retrieval evaluation` step in quick and full CI checks ranks and
passages against a real local writer and reader. It runs once on the first
quick shard with the full binary from the shared build. To repeat the step
from the repository root with Python 3.11 or newer, run

```sh
scripts/ci --step="retrieval evaluation"
```

To compare two fresh runs with that binary, run

```sh
scripts/eval-retrieval --binary target/ci-build/full/fyrr > target/first.json
scripts/eval-retrieval --binary target/ci-build/full/fyrr > target/second.json
cmp target/first.json target/second.json
```

Each run publishes 831 rows in one HTTP write to fresh local storage, stops
the writer and checks the same publication ID on every strong read. All
64-dimensional vectors come from the script. Only loopback HTTP is used.
The JSON omits timings and random publication IDs.

## Judged questions

Ann and Ben each ask the same twelve questions in lexical, vector and default
hybrid mode. Both dense runs supply the same vector alongside the text.
Each hit's excerpt is fetched with its record, revision and codepoint offsets.
Both responses must agree with the fixture text and its independently
computed record revision.

A changed rank or passage result fails the step. The error gives the question,
reader, mode, document, expected and actual results and a repeat command.
Rank zero means the document missed the top ten. If a change improves a
result, check the answer and update the ranks in `CASES` or remove the
document from `PASSAGE_MISSES` in the same pull request.

### Single-document questions

The report gives scores by reader (`readers`), by question (`slices`) and
overall. The denominator `n` counts answerable reader-question pairs, ten for
Ann and nine for Ben. Recall@10 counts ranks 1–10, nDCG@10 averages
`1/log2(rank+1)` with zero for misses, and passage success requires the
judged text in the returned window.

| Mode | Documents | nDCG@10 | Passage and revision |
| --- | ---: | ---: | ---: |
| Lexical | 9/19 | 0.4737 | 7/19 |
| Vector | 19/19 | 0.9223 | 17/19 |
| Hybrid | 19/19 | 0.9612 | 17/19 |

- The default analyzer finds only the 39-byte ASCII token. The 40-character
  SHA-1, 64 digits and twenty `ř` (40 UTF-8 bytes) all miss lexically. Hybrid
  finds all four. Each identifier has its own slice.
- The train fare paraphrase ranks behind a timetable.
- Solstice occurs only in the indexed title. For this question alone, lexical
  and hybrid queries explicitly set `query_attributes` to `[{"attribute":"title"}]`.
- Orchid finds the right document but its 80-character excerpt misses the
  shipping date.
- All three modes find the training date for “Kdy začíná školení?”. The
  unaccented “Kdo prevezme zasilku?” misses “Zásilku převezme Jiří.” in
  lexical mode. Vector and hybrid search find it.
- Only Ann can read Cobalt. Ben's question has no accessible answer and is
  counted separately. The report gives the number of hits Ben's vector and
  hybrid queries return. Unrelated hits are allowed. A denied hit in either
  evaluation or a nonempty direct fetch of Cobalt by Ben fails the run.

### Two-document questions

The Atlas ticket names the team and the discussion gives the shipping day.
The Lumen change identifies the old port and the correction gives the new
one. For each question, `two_documents` records each document's rank and
passage result in the same response. All three modes must return both
passages at ranks one and two for both readers (4/4 pairs per mode).

## Held-out vectors

Two queries (seed 1994) run under each key with four section filters. Each
default vector search is paired with an exhaustive `exact: true` search under
the same grant and filter. The extra eleventh neighbor detects cutoff ties.
The wide section holds 800 generated vectors (seed 1729), 700 visible to Ben.

Both local reader keys have the `read` and `admin` roles to request
[diagnostics](../http-search.md#executed-search-path). Their grants still
limit which rows they see. The report takes `path` from
`metadata.telemetry.diagnostics.dense.route`. Four wide queries must use
`indexed`. Eight use `exact_fallback`, including four deliberate cutoff ties.
Four empty responses omit diagnostics and are marked `empty`.

Only the four indexed queries count toward ANN recall. It divides the sum
of overlaps by the sum of expected counts, `min(10, eligible)` per query.
A missing neighbor counts as a miss. An unexpected route, an incomplete
reference, a short list or zero overlap fails the run.

Use `scripts/bench-filtered-recall` and `scripts/bench-scale` for larger
measurements. These synthetic judgments check behavior and say nothing
about model quality or latency.
