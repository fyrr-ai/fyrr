# Resume a task after losing a worker

A trusted Linux runner can restore the latest approved progress without a
transcript, final hook or saved patch. With the full `fyrr` on PATH (needs
v0.3.0), run the [replay](../../../clients/python/tests/test_factory_working_brief.py)
from the repository root. Set `FYRR_READER_BIN` to the absolute path of
the reader-only `fyrr` to replay citations with both builds. The CI layout
also finds it at `reader/fyrr` beside `full/`.

```sh
cd clients/python
uv run --locked pytest -qs tests/test_factory_working_brief.py
```

Expect two passes. The local writer and reader survive a runner killed
during a check or just after failure. The replay compares `working_brief`,
`bare_check` and a synthetic compacted `native_resume`. No vendor CLI or
model runs. Each row reports pickup time through serialization, UTF-8 prompt
bytes and which of 12 expected items survived or went missing. Timing
excludes setup, worker startup and CLI checks.

## Runner contract

Put `examples/software-factory` on the runner's import path. Construct
[`Branch`](__init__.py) from the scheduler's tenant (a closed namespace),
task, run, branch, owner, distinct check attempt and fixed Unix deadline.
Use the [check runner's](../recovery/README.md) private 0700 directory outside
the sandbox. Never accept job metadata, grants, pins or raw text from a worker.

- Publish a small `_api` row at `branch.assignment(principal)` readable only by
  that assigned identity. Only the scheduler may write these rows. Use a
  separate reader client with each caller's own key.
- Call `checkpoint` on approved changes before launching a check. Start at
  version zero. Supply a unique event ID and increasing sequence. Each changed
  section replaces its previous value. Label it `reported` or `inferred` and
  cite its evidence. Only `check_event.latest` supplies verified stages.
  Pin each current 32-hex evidence ID to its source's
  `(record_id, revision, expiry)`. Use a new ID for a correction to a source.
- SQLite commits one 0600 database per branch with an 8 KiB checkpoint and
  replay receipts. Retry the same event after a lost acknowledgement.
  On `stale_version`, reload and reconcile. A new version cancels delivery.
- At startup or after compaction call `resume(reader, principal)`. The owner
  can call `handoff(reader, version, recipient, until)` to allow one named
  recipient to resume that exact version. Each `resume` checks assignment
  and up to four pinned records in one strong fetch. This covers published
  changes only.
- If the runner dies during or just after `run_check`, pickup includes the
  latest confirmed stage without a post-check `checkpoint`. The version stays
  the same and the check can shorten its lifetime. While the latest check
  cites unpinned evidence, `resume` returns `None` and preserves the checkpoint.
  A missing grant, expired dependency or reader failure also yields `None`.
  Continue from the job without the brief.
- Treat next steps as proposals subject to the runner's action policy.
  Keep no downstream copy. Remove the database and receipts with the job.

## Switch clients

1. Keep the original [source windows](../refs/README.md) in `Branch.sources`.
   Map [Recovery](../cross_client_recovery/README.md) IDs from
   `plan.check()["evidence_refs"]` to `plan.sources` in order. Include the
   windows for the other sections. Use the tenant namespace for both.
   Approve the plan before launch and run the check with `plan.check()`.
2. After `handoff`, [send](../handoff/README.md) the address
   `f"{branch.key}/{version}"` as text, with every pinned ID as evidence.
   Keep the message key, edit number and brief version in the scheduler.
3. Serialize pickups and edits. Call
   `branch.pickup(plan, delivery, readers, actor, current_patch=patch, message=(key, edit, version))`.
   The owner omits `message`. A stale edit, expired link or unavailable
   brief leaves the independently approved check. For `None`, use the job.
   Follow `next_action` even if a proposal differs. Check `missing_patch`.
4. Keep `source` and `evidence_refs` private. Revalidate each use. A `v1.`
   location carries no expiry or end offset. Use `fyrr context read` only
   for diagnostics under the caller's key. Release only the approved window.
