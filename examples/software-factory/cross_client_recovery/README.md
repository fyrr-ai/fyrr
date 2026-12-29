# Restart a check in a different worker (needs v0.3.0)

After a crash, a fresh worker can see which check ran and what to try next.
The runner needs no final note, session hook, transcript, commit or pull
request. It cannot recover an unsaved diff or an unconfirmed exit code.

## Run the crash fixture

Start at the repository root with uv and the full `fyrr` on PATH.
To exercise both builds, use the CI layout with `full/` on PATH and
`reader/fyrr` in the sibling directory.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_cross_client_recovery.py
```

Expect three passes. The [fixture](../../../clients/python/tests/test_factory_cross_client_recovery.py)
uses fresh Python processes and directories, a local reader and writer, and two
reader identities. The client labels are synthetic (fixture version v1).
No vendor CLI, account or model is used. The runner executes the local
`fyrr context read` binaries with the replacement's reader key. Each
successful replay prints the build and `2 ok` for the test and its dependency.

| Sender | Replacement | Killed before result | Killed after failure |
| --- | --- | --- | --- |
| Claude Code | Codex | Restore patch and rerun cart | Retry cart |
| Codex | Gemini CLI | Restore patch and rerun cart | Retry cart |
| Gemini CLI | Claude Code | Restore patch and rerun cart | Retry cart |

All pairs also retry a failed check after a normal exit and rerun cart on
an amended patch or a changed dependency. A revoked grant, unavailable
source or reader, or absent approval yields no state. The fixture simulates
a timeout in the grant provider and replays both references after it recovers.

## Connect a trusted scheduler

Keep all inputs and clients outside worker sandboxes. Put `examples/software-factory`
on the Python path. Serialize checks and restarts per attempt.

1. Construct [Recovery](__init__.py) from the scheduler's [Job](../task_memory/README.md),
   run, attempt, starting sequence, check ID and one tenant-owned namespace.
   Retain one to five original [EvidenceRef](../refs/README.md) windows in
   `sources`, with the source job or test first. Use each `(source, root)`
   only once, since the batch fetch accepts one window per document. Supply
   the original patch ID when known. Set `dirty=True` for uncommitted changes
   without an ID.
2. Map the opaque IDs in `plan.check()["evidence_refs"]` to those windows in
   order. Configure TaskMemory in a dedicated closed namespace. Its `current`
   callback must verify the live assignment, run, attempt, branch and revision.
   Its `can_read` callback must confirm repository access and each original
   source's current version and grant for that actor, including supersession.
   Raise on uncertainty. Use unique assignment IDs.
3. Before launch, require `plan.approve(memory)` for recovery. This registers
   only a machine permission with a fixed purpose and no worker text. Pass
   `job=plan.check()`, the author's principal and a positive retry window to
   [run_check](../recovery/README.md). Keep the plan and private store across
   worker crashes. Withdraw the permission using `plan.approval_id`, version 1.
   Follow TaskMemory's retirement and cleanup rules even without a restart.
4. Call `plan.resume(store, memory, readers, actor, current_patch=patch)`
   with the authenticated replacement and a runner-owned map of reader-only
   clients by identity. Supply the checkout's patch ID or `None`. Set
   `dependencies_changed=True` for changed build inputs. Require a fresh
   decision on each use. Never forward a cached response.

Only pass the returned dictionary to the worker. Use `source.namespace` and
`source.document` for a strong fetch under that worker's identity. Treat
`check_id` as a scheduler identifier. A failure says nothing about its cause.
`missing_patch` and `lost_result` mark gaps even if the other field is false.
An unrecorded dirty checkout keeps `missing_patch` true even if the next
worker supplies a patch. `rerun_amended_patch` checks that new patch.
For `None`, withhold everything and request a fresh assignment or retry once
the source is available. Never substitute a different search hit.

The returned `evidence_refs` are ordered `v1.` locations. Keep these
reversible references private. For [CLI replay](../refs/README.md#replay-a-cli-citation),
the runner sends `{"evidence_refs": state["evidence_refs"]}` as JSON on
standard input to `fyrr context read` in `source.namespace` under the
replacement's identity. The CLI can read past the approved end. Use the
saved windows when releasing excerpts. The opaque IDs in `plan.check()`
stay in the runner and cannot be used for CLI replay.
