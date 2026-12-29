# Keep one finding for the life of a task

A trusted Python runner can save a short finding, correct it and recall it by ID
until the assignment ends. This example needs v0.3.0 and
[fyrr-client](../../../clients/python). Try it with `fyrr` on PATH from the repository root.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_task_memory.py
```

## Connect the runner

Use a fresh `task-memory-` namespace on a private [HTTP deployment](../../../docs/http-write.md).
Keep personal notes separate. Use keyword-only indexing or a trusted local embedder.
Give only the runner a key with `namespace_prefix` restricted to that namespace,
roles `read`, `write` and `admin` (conditions require it), and a unique `usr:` reader.
Set [delete_version_retention](../../../docs/http-write.md#versioned-deletes-needs-v030)
on every writer to cover late writes. Workers get no store route, key or database.

Import `Job` and `TaskMemory` from `task_memory` with `examples/software-factory` on
the Python path. Construct `TaskMemory(client, namespace, reader, database, current, can_read)`
with the runner's Client, its reader token and a durable SQLite path in a private
directory. Call `setup()` once. All processes on this host share that file. SQLite
serializes operations across the namespace. Never reset it on restart or restore.

Call `run(job, actor, request)`. Authenticate the actor and build the Job from runner
state. Mint a unique opaque ID for each new finding and reuse it on retry. Only the
runner sets this initial ID, the maximum Unix deadline and any explicit recipients.
Bind every source dependency in `evidence_refs`. Keep assignment IDs unique across
reassignments. These are complete runner requests in sequence.

```json
[
  {"op":"remember","id":"f1","text":"Čaj 📦","reason":"timeout","evidence_refs":["incident:7"]},
  {"op":"inspect","id":"f1"},
  {"op":"correct","id":"f1","version":1,"text":"once","reason":"retested"},
  {"op":"recall","id":"f1"},
  {"op":"withdraw","id":"f1","version":2}
]
```

The first four return the current `task_finding` stored as JSON in the document text
(16 KiB total). Only the author edits or inspects. A correction replaces text and
reason, preserves evidence and links to the previous version via `supersedes`.
Recall requires both the original and current audience. Only disclose a fresh
result, including when making hints. Never reuse cached text.

- `can_read(job, actor, ref)` must confirm live access to the repo and each source.
- `current(job)` must confirm the assignment, revision and scope are still valid.
  Return false for permanent invalidation. Raise on uncertainty in either callback.
- For a decision covering the whole read, pass `confirm=callback` to `run`.
  After the individual checks, `callback(job, actor, refs)` must confirm the
  live assignment, role, repo and all citations together. Only `True` permits
  disclosure. The deadline is checked again on return. A withheld reply can
  follow a successful write. See the [runner drill](../memory_proofs/).
- Missing, forbidden, unverifiable and expired findings all return `{"error":"withheld"}`.
  Fix `invalid_request` fields or inspect again after `stale_edit` or `unavailable`.

At closure, reassignment, invalidation or expiry, run inspect under the original job
with the updated authority even if nobody recalls it. Denial takes effect on every
access. Withdrawal returns `{"status":"withdrawn","id":"f1"}` once denial is durable.
The author can withdraw even without source access. Before sending the first write,
the runner saves its scope, deadline and content digest in SQLite. If the outcome is
unknown, retry the same request or withdraw the pending ID under the original job.
Closing inspect retires pending IDs too. Unknown and foreign IDs stay withheld.

Retry `cleanup(id)` for SQLite `retired` rows with `deleted=0`. Keep these tombstones.
Only the retention owner sets `copies_removed=1` after confirming removal of old
publications, caches and backups. Active deletion alone proves none of that.
