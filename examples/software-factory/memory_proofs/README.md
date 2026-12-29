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

Construct `Runner(memory, capture, confirm)`. Keep `TaskMemory` private.
For each result, `confirm(job, actor, refs)` must give one decision on the
current assignment, actor's role and every reference (repo first). Use one
consistent authority snapshot or a checked revision covering all grants.
If unavailable, raise or return false. Keep this final check local and bounded.
Only literal true allows disclosure. Separate lookups cannot establish this
decision, and it cannot cover changes after the decision. Never retry as
another actor. Withdrawal needs no grant.

The drill changes roles and earlier grants while resolving the last citation.
Pass the latest plausible time to
`TaskMemory.clock` and raise if the bound is unknown. A bound reaching expiry
retires the ID. At times 199, 200 and 201 the deadline is 200 and the reader
serves the same publication. Already delivered text cannot be recalled.

## Retention and restore

| Owner and copy | Removal deadline or trigger |
| --- | --- |
| Runner, saved pointer | Drop on the events above. At closure, invalidation or expiry send an author inspect for each ID, including pending writes. Access checks work even if that event is late. |
| Runner, active document | Attempt deletion on retirement. Retry `cleanup` on writer recovery until a strong fetch confirms absence. There is no bounded completion time during an outage. |
| Runner, SQLite | Retirement removes pending scope and digest. Keep retired IDs indefinitely, independently of storage backups. Never reuse IDs. Drop restore digests after successful verification. |
| Writer, delete version | Keep for seven days on every writer, then maintenance can remove it. Only conditional writes observe it. The SQLite denial outlives it. |
| Storage operator, old files | [Maintenance](../../../docs/operations.md#what-a-delete-leaves-and-until-when) rewrites active files and drops old versions after the purge window and an hour out of service. Temporary files can remain for seven days plus the wait for maintenance. No hard erasure bound. |
| Operator, mirror, snapshots and bucket versions | Discard the old mirror at cutover. Delete drill copies at teardown. Set and verify backup and noncurrent version deadlines separately in production. No automatic deadline here. |

### Restore while workers are disconnected

1. Stop all runner processes and drain writes. Keep the **current** independent
   SQLite file. Stop if missing or rolled back. From trusted current state,
   collect each active finding including its latest correction. If uncertain,
   keep access closed until verified or retire that ID under the original job.
2. Before switching storage, call `runner.begin_restore(active)` with those
   complete records, or an empty list for a closed namespace. This clears
   the cursor, resets deletion and copy confirmations and saves IDs and
   digests in SQLite. Retry with the same records. If the list was wrong,
   independently verify the complete list and call `runner.correct_restore(active)`
   offline. This replaces only the expected findings. Access stays closed
   across restarts and retired IDs stay retired.
3. [Copy the backup back](../../../docs/backup.md#copy-a-backup-back) to a new
   root with restricted keys and a fresh mirror. Replay missing creations
   and corrections in order through the operator's private `TaskMemory`
   with the original author and live checks.
4. **Resolve withdrawals before purging.** The caller must durably retain the
   original assignment, authenticated author, ID and requested version until
   the runner returns `withdrawn` for that ID. A backup can hold an earlier
   version (`stale_edit`) or lack the finding (`withheld`). Inspect stays
   closed. After replay, repeat each unconfirmed request as its original
   author under the original job, even after restart. Never substitute the
   backup's version. If any request remains unconfirmed, keep workers
   disconnected and investigate. The runner does not track these requests.
5. Call `runner.purge_restored()`. It replays deletes and verifies the active
   count and every digest. A call without an open restore raises an error and
   changes nothing. If the reply was lost, repeat `begin_restore` with the
   last verified list before retrying. Keep workers disconnected on failure.
6. Only after success, recheck assignments and rights and reconnect workers.
   Only the retention owner may set `copies_removed` after verifying all
   copies are gone.

The runner has no timer. The test counts HTTP and authority calls and checks
the writer's object-store diagnostics during a quiet second after maintenance
settles. The writer's own periodic checks still have their normal cost.
