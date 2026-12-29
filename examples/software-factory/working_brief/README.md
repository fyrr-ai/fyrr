# Resume a task after losing a worker

A trusted Linux runner can restore the latest approved progress without a
transcript, final hook or saved patch. With the full `fyrr` on PATH (needs
v0.3.0), run the [replay](../../../clients/python/tests/test_factory_working_brief.py)
from the repository root.

```sh
cd clients/python
uv run --locked pytest -qs tests/test_factory_working_brief.py
```

The replay starts a local writer and reader, kills a runner after a checkpoint
and reports pickup time including serialization, UTF-8 prompt bytes and how
many of five expected items survived. Client switches and the compacted native
session are fixtures. No model or vendor CLI runs.

## Runner contract

Put `examples/software-factory` on the runner's import path. Construct
[`Branch`](__init__.py) from the scheduler's tenant (a closed namespace),
task, run, branch, owner, distinct check attempt and fixed Unix deadline.
Use the [check runner's](../recovery/README.md) private 0700 directory outside
the sandbox. Never accept job metadata, grants, pins or raw text from a worker.

- Publish a small `_api` row at `branch.assignment(principal)` readable only by
  that assigned identity. Only the scheduler may write these rows. Use a
  separate reader client with each caller's own key.
- Call `checkpoint` on approved changes and check acknowledgements. Start at
  version zero. Supply a unique event ID and increasing sequence. Each changed
  section replaces its previous value. Label it `reported` or `inferred` and
  cite its evidence. Only `check_event.latest` supplies verified stages.
  Map every current 32-hex evidence ID to its matching `_api` root's
  `(record_id, revision, expiry)`. Use a new ID for a correction to a source.
- SQLite commits one 0600 database per branch with an 8 KiB checkpoint and
  replay receipts. Retry the same event after a lost acknowledgement.
  On `stale_version`, reload and reconcile. A new version cancels delivery.
- At startup or after compaction call `resume(reader, principal)`. The owner
  can call `handoff(reader, version, recipient, until)` to allow one named
  recipient to resume that exact version. Every pickup checks assignment
  and up to four pinned records in one strong fetch. This covers published
  changes only. A changed check, missing grant, expired dependency or reader
  failure yields `None`. Continue from the job without the brief.
- Treat next steps as proposals subject to the runner's action policy.
  Keep no downstream copy. Remove the database and receipts with the job.
