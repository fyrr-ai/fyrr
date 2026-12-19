# Reader memory budget investigation

This is a controlled diagnostic of the preserved 20,000-document release index,
not a new benchmark headline or a retrieval change. The original Lambda runs
changed both reader memory budget and function allocation; CPU entitlement and
runtime windows therefore differed as well. Their result variation does not
isolate a memory-budget effect.

## Protocol

Use the same release binary, immutable publication, identity and retrieval policy
in four fresh-process arms: 2304 MiB, 1536 MiB, 1536 MiB, 2304 MiB. Fix CPU affinity
and `LANCE_CPU_THREADS` to two, run the 250 literal questions in the same seed-1729
order, and preserve the default ten-second search deadline and candidate limits.
Each arm performs the same inventory check and first-question warmup. Keep all
TOML fields and the replay endpoint identical except `reader.memory_max_bytes`.

Freeze the 250 `voyage-4` query vectors once with `input_type = "query"` and 1024
dimensions. Replay them from an owned loopback service in every arm: no external
provider calls occur during the comparison. Vector capture has a separate
$0.10 cap and a persistent reservation ledger; uncertain attempts retain their
reservation. Run on an owned copy of the index so neither a writer nor mirror
activity can change the preserved source.

`scripts/reader-memory-ab` checks matching provider inputs/configurations and
retains per-arm readiness, inventory, raw ordered hit IDs and scores, response
metadata, stderr, and cross-arm/repeated-arm comparisons. It also records input
hashes and a host/process snapshot. Output belongs under `target/`; it is private
operator evidence rather than a committed corpus or credential artifact.

## Source analysis

`PreparationReservation::pool` subtracts startup RSS, headroom and the shared
128 MiB authorization-cache allowance from `reader.memory_max_bytes`. Warm and
cold preparation claims and native caches share the remaining pool. Candidate
limits are configured independently in `namespace.retrieval`.

If the warm claim does not fit, `PreparationReservation::acquire` can admit a cold
generation. Initial admission first requires space for two warm claims and
native cache minima; if that minimum cannot fit, startup instead refuses with
`preparation_budget_impossible`. `PreparedReader::dense` on a cold generation
bypasses prepared partition maps and
calls `native_dense_rows` with indexed search disabled. That exact KNN path can
produce a different candidate set from ANN. An undersized native cache alone
keeps indexed search; cache degradation is reported in readiness and telemetry.

`metadata.degraded` identifies skipped lanes, such as dense retrieval after a
query-embedding failure. It does not identify every cache/preparation fallback.
An empty degraded list alone therefore does not establish identical execution.
Check readiness, `generation_preparation` events, routing, dense/lexical candidate
counts, cutoff-tie counters, response truncation, and deadline/errors together.

Lexical cutoff ties have an explicit fetch bound and counter; dense rescoring also
has an explicit depth/tie bound. Neither is scaled directly by the memory setting.
A preparation-path switch, a failed memory reservation or a deadline can still
change the observed outcome. No ranking behavior is changed by this investigation.

## Result

Not yet measured: the four-arm run committed no results file; its retained
output under `target/investigation/memory-ab-results/` is private operator
evidence, not a published result. Rerun with `scripts/reader-memory-ab` and the
protocol above.

Qualitatively, that run did not reproduce the Lambda ranking variation with
the memory setting alone: every arm answered every query, ordered hit IDs,
revisions and scores matched across all arms including the repeats, and no
arm reported errors, degraded lanes, response truncation or
generation-degradation events. Both startup checks reported `serving`, not a
cold generation, so the budget did not bind the preparation/cache path or
change candidate limits. No latency comparison is claimed.

The original Lambda cause remains unresolved: its allocations also changed CPU
entitlement and execution windows, and its original query vectors were not
saved. No ranking or retrieval behavior is changed.

The preserved publication already had one quarantined file, so its searchable
documents are fewer than its physical rows. This investigation did not
reingest or repair that index.
