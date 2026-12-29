# See who is investigating the same change

A trusted runner can show workers overlapping edits and questions that still
need a human answer. Hints never block edits. This example needs v0.3.0.
With `fyrr` on PATH, replay two Git worktrees from the repository root.

```sh
cd clients/python
uv run --locked pytest tests/test_factory_shared_activity.py
```

## Connect your runner

Set up a separate [TaskMemory](../task_memory/) namespace and SQLite file
for activity only. Keep both private. Use the same live `current` and
`can_read` callbacks and cleanup procedure. Give each assignment a unique
opaque lowercase ID (up to 64 letters, digits or hyphens). Use it as the
[check run](../recovery/) ID with the job author as principal. Keep the
check directory private. Never reuse IDs or expose raw recall to workers.

With `examples/software-factory` on the Python path, use the runner's
authenticated actor, current Jobs and approved status fields. For example,
the runner can compare a reviewer's work against a planner's assignment.

```python
from shared_activity import Activity

planner = Activity(memory, checks, job, enabled=True)
target = dict(paths=("cart.py",), symbol_refs=("cart.total",))
planner.publish(
    1, now, role="planner", blocking_question="Which currency?", next_known_step="Round", **target
)
hint = planner.hint(actor, reviewer_job, **target)
if hint.get("pending_answer"):
    planner.answer(human, reply_ref, "EUR", version=hint["version"], event_seq=2, event_ts=now)
```

- Sharing defaults off. Feed only reviewed summaries, never prompts, logs,
  diffs or credentials. Allow up to 32 paths and symbols combined, 256
  characters per field and 16 KiB per finding. Use Unix seconds, a fixed
  `job.expires_at` and increasing event sequences. The runner remembers the
  highest sequence in SQLite even for duplicate content. Duplicates leave
  the published age and version unchanged and make no fyrr write. Corrections
  need the latest version. Answers expire with the assignment.
- Ask once per candidate from the runner's current assignments. Keep only
  `active` hints. They match the same task, a shared path or a possible
  symbol conflict within one tenant and repository. Separate branches can
  still overlap. Filter on `pending_answer` to route questions through your
  existing system. There is no background polling or scheduler action.
- Require the original and current audience, task, repository, each path,
  symbol and reply source. Resolve each reference in its job scope. On
  denial or lost contact return only `{"status":"unknown","advisory_only":true}`.
  Never cache hints. At read time `last_verified_check` joins the latest
  acknowledged exit for this attempt and revision with live evidence rights.
  Missing, unreadable, invalid, unconfirmed, patch-specific or expired results
  leave only `last_verified_check` set to `unknown`.
- On opt-out, cancellation, reassignment or expiry invalidate the assignment
  in `current` and call `planner.withdraw()` even if no one asks. Keep the
  tombstone across restarts. Retry failed cleanup as for task memory.
