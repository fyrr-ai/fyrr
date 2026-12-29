# Avoid repeating a failed batch

Replay two jobs per agent on a local writer and reader. Needs v0.3.0.
From the repository root with uv and the full `fyrr` on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_auto_learning.py
```

Expect three passes with the full build. Set `FYRR_READER_BIN` to the reader-only
executable to run all three tests with both readers (six passes). An empty or
unset value looks for `reader/fyrr` beside `full/fyrr`. The writer always uses
the full build. Only the test deployment disables writer maintenance so that
the two identities can check the same publication.

Compare repeated failures, unsupported claims, accepted jobs,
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

## Resolve advice at pickup

Learning stays off by default. A [working brief](../working_brief/) can
change hands without sharing a candidate. Checkpoint the approved goal and
its evidence. Send only the brief address. Keep candidate text, fingerprints
and review receipts out of the brief and message.

1. Use the same owner-side [Decisions](../decisions/) for the
   [review journal](../memory_review/) and [code memory](../code_memory/).
   Submit under the candidate fingerprint as the topic, with the lesson
   owner as author and the lesson expiry as the deadline. Cite the published
   source first. Scope the review to the job branch, revision, source path
   and `MAX_BATCH`. Include the source owner and named recipient in the audience.
2. The owner confirms the review on the default branch. Bind its private
   promotion topic and exact review to the fingerprint with `Memory.bind`.
   Approve the durable share separately. For a replacement, confirm it,
   supersede its predecessor and bind the new promotion.
3. After `Branch.pickup` returns the expected brief for this job, call
   `runner.reviewed(actor, journal, memory)` for that recipient. Display
   the returned reason alongside the brief for this pickup only. Serialize
   pickups with edits and withdrawals. A missing result leaves the brief
   usable without advice.

Only a single active review matching actionable `current` or `moved` code
can supply advice. A changed or removed definition, pending replacement
with two confirmed versions, withdrawn review, expired candidate or lost
grant suppresses it. Never use a saved hint or raw candidate as a fallback.
