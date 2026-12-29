# One reply for a task (needs v0.3.0)

Give a worker the relevant code, prior decisions and active work within one
UTF-8 byte limit. The [payment retry replay](../../../clients/python/tests/test_factory_task_context.py)
compares one request with three separate requests for each of two workers
and a separate reviewer. Put the full `fyrr` on `PATH` and set
`FYRR_READER_BIN` to the reader-only executable or use the CI layout with
`full/fyrr` and `reader/fyrr` side by side. From the repository root, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_task_context.py
```

Expect one passing test and two sets of totals across Ann, Bob and the
reviewer. Each gets one 6144-byte reply or three 2048-byte replies. Both
paths return the same visible evidence. Code needed for both the change
and active work appears once in the combined reply.

Each `Run.read` makes one final strong query. The totals include the
upstream HTTP queries and fetches, including owner reads. Input and output
estimate one token per four bytes, rounded up per request body and per
delivered JSON reply. `storage` sums reader telemetry (`s3_requests`) after
warmup. A zero on local storage says nothing about filesystem reads.
`checks` counts live row checks, `grants` counts path and activity checks
and `assignments` counts task assignment checks. Publication, warmup and
the separate CLI replay are outside the comparison.

The replay uses the checked-in SCIP chain for the retry call and the batch
limit example for a failed payment batch and its successful retry. It also
removes one compiler artifact and checks that `compiler` appears in `gaps`.
Missing history feeds and unknown test coverage remain explicit.

## Connect a trusted runner

Keep one [Run](__init__.py) per identity and task outside the sandbox.
Serialize calls. Give it a dedicated reader `Client` with `max_retries=0`
and a closed namespace. Publish one write API row per record. Use `project`
for the repo, string attributes `task_key`, `rev_group`, `kind`, `topic` and
`stance`, integer `expires_at` (Unix seconds) and boolean `approved`.
Use `kind="code"` for exact code and `kind="lesson"` for reviewed lessons.
For startup handoff, set a web `source_uri` and the boolean attribute
`active` on the selected row.
Different stances on the same nonempty topic signal disagreement.

- `assignment(request)` must verify the caller and task before and after the
  read. Return a fresh `Scope` with authorized revision groups and relevant
  root IDs per enabled source, or `None` to deny. Select up to 32 distinct
  roots locally using the stage and optional repo, ref, revision, change,
  error, role and question. Omit disabled sources. Use `None` for a missing
  tier and an empty tuple for a completed lookup with no matches.
- Supply `select(selection, request)` to add [integrated sources](integrations.py)
  after assignment. Bind the actor, job, approved paths and clients in the
  trusted runner. The same 32-root limit covers local and integrated results.
  Use `startup` with approved documents and a shared [Handoff](../refs/README.md).
  Pass a fresh permission-filtered [impact report](../code_impact/README.md)
  to `impact`. Call `history` for the path and `linked` for a reviewed target.
  `failure` uses one [Recall](../error_recall/README.md) per run. A manual
  query rechecks the failure and its approved references independently.
- For `activity`, `brief` and `lesson`, supply separate published rows for the
  blocking question or next step, checkpoint goal and approved decision.
  The runner omits a question once someone answers it.
  Publish only summaries independently safe for the row's readers. Keep
  private journals and grants outside the namespace. The runner compares
  these texts exactly on every read. Other sources pin the published record
  and revision. Only use records approved for release in full.
- `live(client, request, hit)` must confirm current grants, version and all
  underlying evidence for that identity. Return exactly `True` to release,
  `False` to withhold or `None` on outage. Treat all text as untrusted data.
- Call `run.read(Request("payment-retry"), budget_bytes=6144)`. Send the
  returned bytes unchanged. The minimum budget is 128 bytes. Proactive
  stages are `startup`, `first_failure`, `relevant_change`, `compaction`,
  `handoff` and `review`. Use `proactive=False` for on-demand delivery only.
  A manual question or `stage="manual"` bypasses repeat suppression.

Check `status` and `gaps`. An `empty` answer has no new visible items.
The `linked_memory` gap means no reviewed advice is actionable. A missing
or changed pinned row or a pinned lesson without approval adds `stale`.
For `stale` or `unavailable`, refresh the source or restore access.
A `partial` answer with `more` can end mid-record. Request full detail
explicitly with the same task, a larger budget and `evidence_ref` from the
item. Include the same error category for a failed check. The runner
rechecks the published record and live grants on every read. To verify
published access separately, pass `{"evidence_refs":["v1.…"]}` on stdin to
`fyrr context read` under that reader's key and namespace. The CLI has no
access to the runner's assignment or live checks.
