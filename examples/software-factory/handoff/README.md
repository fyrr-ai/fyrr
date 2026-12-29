# Send a finding to one assigned worker

A worker can keep a private note or ask a teammate to pick it up after a restart.
The sender gets a stable reference and can correct or withdraw the finding.
This Python runner example needs v0.3.0. The Rust CLI does not expose these commands yet.

With the full `fyrr` on PATH, run the two-worker example from the repository root.

```sh
cd clients/python
uv run --locked pytest tests/test_factory_handoff.py
```

## Connect the runner

Follow [task memory](../task_memory/README.md) to provision a closed namespace and
a shared SQLite job database in a runner-owned directory with mode `0700`. Keep the
database, lock file, source credentials and raw task operations outside worker
sandboxes. Only the runner accesses the writer. Reader MCP tools stay read-only.

Import `Handoff` from `handoff` with `examples/software-factory` on the Python path.
For each request, call
`Handoff(memory, reviewer, passed, inbox).run(job, actor, key, argv, stdin)`.

- Authenticate the actor and load the original job, its current allowed readers
  and maximum deadline from the scheduler. Use tenant-local identities and a fresh
  assignment ID on reassignment. Set `reviewer` to the current reviewer or `None`.
- Generate `key` with `uuid4().hex` once per new request and persist it before
  dispatch. Reuse it on retries. Resolve existing references under the original job.
- Supply a `TaskMemory` whose `current` checks the live assignment, branch and revision
  and whose `can_read` checks each source. List every dependency in the finding.
  On closure or expiry, inspect under the original job and run task memory cleanup.
- `inbox(actor)` selects a private callback. Its only argument is the opaque key.
  Recall synchronously or queue the key for later. Coalesce duplicate wakeups by
  key and process each returned `(id, version)` once. Always recall for fresh text.
- `passed(job, actor)` must confirm a recorded independent pass for this assignment
  and revision. Until then, a reviewer or flagged conclusion stays withheld.
  Retry recall after the pass. Never log stdin, callback exceptions or results.

## Worker requests

| Arguments in `argv` | Effect |
| --- | --- |
| `remember` | Save privately. |
| `send AGENT` | Address one allowed worker. Add `--conclusion` for independent review. |
| `send reviewer` | Pin the current reviewer and require an independent pass. |
| `recall` | Read the current version under live grants. |
| `inspect` | Read the owner's copy and delivery status. |
| `replace VERSION` | Replace text and reason, keeping the audience and sources. |
| `withdraw VERSION` | Stop further pickup. |

For a new finding, stream one JSON object on stdin. For a replacement, omit
`evidence_refs`. Task memory limits the complete stored record to 16 KiB.

```json
{"text":"Čaj 📦","reason":"timeout","evidence_refs":["incident:7"]}
```

The owner sees `saved` for a private note, `pending` before pickup, `received` after
recall and `withdrawn` after cancellation. For `unavailable`, inspect before retrying
the same send. On `stale_edit`, inspect and edit the latest version. Unknown and
forbidden references both return `withheld`. Fix malformed input on `invalid_request`.
