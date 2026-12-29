# Check task memory across an outage and a restore

Run this drill before giving workers [task memory](../task_memory/). It needs
v0.3.0, a full `fyrr` on PATH and uv. From the repository root run

```sh
cd clients/python
uv run --locked pytest tests/test_factory_memory_proofs.py
```

Expect `1 passed`. The test starts private keyword-only HTTP services, stops
the writer, restarts it and copies a backup into fresh local storage. A failure
means keep the worker interface closed and check the failing assertion.

## What can reach a worker

Serialize requests in one trusted runner. Authenticate the actor, load the
current job and capture policy on every restart, and assign new IDs there.
Keep the runner, SQLite file, keys, mirror, logs and backups outside worker
processes. Only the runner has a memory key. The test gives the worker a
read key scoped to `source-` and checks HTTP 403 even for known memory IDs.

| Route | Disclosure rule |
| --- | --- |
| Recall by ID, author inspect | `TaskMemory.run` checks retirement, assignment, revision, original and current audience, repository, every citation and deadline. Denial returns no ID, text or count. |
| Remember, retry and correct | Same checks for returned findings. Turning capture off blocks these calls without hiding existing findings. |
| Withdraw | Only the author can withdraw. Acknowledges the supplied ID after durable retirement, even without source access. |
| Saved page, cursor, cached brief or summary | One opaque cursor points to an actor, ID and version. `brief` recalls again before returning text. No cached text or grant. A correction, withdrawal, denial on replay or restart invalidates the pointer. |
| Search, query, raw fetch, scans, filters, aggregates, exports | No runner route. No worker access to the namespace, reports, store, CLI or MCP service. Never proxy arbitrary requests with the runner key. |

The drill changes one citation grant and then the job audience between
calls. Its authority callback can fail for the recipient while still allowing
the author. Never retry as the author. Pass the latest plausible time to
`TaskMemory.clock` and raise if the bound is unknown. A bound reaching expiry
retires the ID. At times 199, 200 and 201 the deadline is 200 and the reader
serves the same publication. Already delivered text cannot be recalled.

## Retention and restore

| Owner and copy | Removal deadline or trigger |
| --- | --- |
| Runner, saved pointer | Drop on the events above. At closure, invalidation or expiry send an author inspect for each ID, including pending writes. Access checks work even if that event is late. |
| Runner, active document | Attempt deletion on retirement. Retry `cleanup` on writer recovery until a strong fetch confirms absence. There is no bounded completion time during an outage. |
| Runner, SQLite | Retirement removes pending scope and digest. Keep retired IDs indefinitely, independently of storage backups. Never reuse IDs. |
| Writer, delete version | Keep for seven days on every writer, then maintenance can remove it. Only conditional writes observe it. The SQLite denial outlives it. |
| Storage operator, old files | [Maintenance](../../../docs/operations.md#what-a-delete-leaves-and-until-when) rewrites active files and drops old versions after the purge window and an hour out of service. Temporary files can remain for seven days plus the wait for maintenance. No hard erasure bound. |
| Operator, mirror, snapshots and bucket versions | Discard the old mirror at cutover. Delete drill copies at teardown. Set and verify backup and noncurrent version deadlines separately in production. No automatic deadline here. |

1. Keep workers disconnected. [Copy the backup back](../../../docs/backup.md#copy-a-backup-back)
   to a new root, publish the restricted keys and start with a fresh mirror.
2. Use the **current** independent SQLite file. Stop if missing or rolled
   back. Reconcile assignments, rights and edits since the snapshot. Retire
   any ID whose latest version cannot be established. The drill restores
   only retired findings, including the version before a correction.
3. Run `Runner.purge_restored()` before reopening. It retries even deletes
   confirmed on the old store. Verify the active count is zero for this closed
   task. On failure keep access closed and retry. Only the retention owner
   may set `copies_removed` after verifying all copies are gone.

The runner has no timer. The test counts HTTP and authority calls and checks
the writer's object-store diagnostics during a quiet second after maintenance
settles. The writer's own periodic checks still have their normal cost.
