# Avoid repeating a failed batch without a handoff

Replay two jobs per agent on a local writer and reader. Needs v0.3.0.
From the repository root with uv and the full `fyrr` on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_auto_learning.py
```

Expect two passes. Compare repeated failures, unsupported claims, accepted jobs,
word and punctuation tokens (source, model input and returned hint), elapsed ms
and synthetic cost units. All arms get the same checkout and ordinary CI.
There are no notes. Extra fields save no retries over confirmed events here.

## Connect a trusted runner

For standalone imports from the repository root, set `PYTHONPATH=examples/software-factory`.
Use [Runner](__init__.py) as in the [test](../../../clients/python/tests/test_factory_auto_learning.py).
Bind authenticated readers and a [Job](../task_memory/) to one closed project namespace.
Set `enabled=True` separately for Claude Code, Codex or Gemini CLI. On each access
`current(actor)` must verify live export rights, assignment and consent, then return
an approved Export or raise. Only the runner supplies these arguments. Use a unique
task as the event ID, the run as assignment and increment the export version on edits.
The runner publishes [check events](../recovery/) at the task ID and its `/retry`
suffix (attempts 1 and 2, sequence 2), plus the revision-bound MAX_BATCH source
at the evidence ID. Mark unstable runs flaky. Call `capture()` on completion.

By default only confirmed events supply signals. Select exact entries from `FIELDS`
with `allow`, independently for visible corrections, batch results, accepted reviews
and CI. Each belongs to the same event. Limit exports to 16 fields and selected
strings to 64 characters. No raw transcripts, desktop scans, shell output, hidden
reasoning, background sharing or remote models. Isolate any local proposer from
the network. Its only input is normalized data. Set its fixed price and journal cap
before use. Keep one SQLite file in a private 0700 directory across restarts.
It reserves cost before inference and retains only digests, states and counts.
Retry interrupted capture to recover by rule without paying twice.

Call `recall(actor, trigger)` on `startup`, `symbol:MAX_BATCH` or `error:batch/8`
for batch 8. Never cache the result. A missing result means proceed without advice.
Only the owner gets a local candidate. Explicit `share` allows a shared_task_finding
for a named task reader. A reviewed_durable_lesson requires human approval of that
exact candidate and recipient with `approved=True`. Both require continuing access
for both identities. Edits and expiry suppress every view. On opt-out or removal
call `withdraw()` as owner even during outages. Retain the tombstone.
