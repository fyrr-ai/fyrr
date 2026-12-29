# Which batch correction should a worker see?

Replay synthetic outcomes before enabling feedback. Needs v0.3.0.
From the repository root with uv and the full `fyrr` binary on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_recall_quality.py
```

Expect five passes per reader. Set `FYRR_READER_BIN` to the reader-only file
to repeat all five with that reader. If unset or empty, the tests look for
`reader/fyrr` beside the `full/` directory on PATH. Both runs use the full
local writer and check that the reader makes no storage writes.
On `publication changed` or `incomplete fetch`, retry the whole call with the
same keys. If reads keep failing, stop the trial and check the deployment.
Never serve a saved result.

## Interpret the replay

The [test](../../../clients/python/tests/test_factory_recall_quality.py) uses
all seven frozen [assignments](../eval/snapshot.json). Earlier confirmed
check failures contradict the exact batch at that revision. Tied choices
keep fixture order through their IDs. On each later assignment, rollback to
`fixed-v1` must reproduce the entire result from before recording feedback.
Only after both arms finish does the
[grader](../eval/replay.py) check the first suggestion against the hidden
workload and review limit.

| Version | Useful | Misleading | Missed | Bad suppressions | Cost per useful correction |
| --- | ---: | ---: | ---: | ---: | ---: |
| fixed-v1 | 1 | 2 | 6 | 0 | 37.00 |
| feedback-v1 | 3 | 0 | 4 | 0 | 13.67 |

A wrong first suggestion is misleading. Every assignment without a correct
first suggestion is a miss, including silence. A withheld eligible answer
that passes grading is a bad suppression. Charge one synthetic unit per
assignment and per feedback event processed, plus ten per suggestion graded.
The two extra useful corrections in this small sample cannot predict live gains.

## Runner boundary

Use one [Replay](__init__.py) per tenant, project and grant set. Bind its
reader to that identity and serialize calls. Only the trusted runner supplies
scope, time, review decisions, immutable evidence pairs and unique retry keys.
Give it a closed namespace. Every use checks published grants and exact text
at one publication. Use a fresh replay when the authorization scope changes.

Require `enabled=True` to record or apply feedback. Append each verdict as
a separate evidence row with task ID, verdict and advice ID separated by
spaces. The original context, advice ID and exact text identify the advice.
Only signals whose supporting rows still match and remain readable count.
A later pass alone proves nothing. Two offers stop repeats on that assignment.
Each task counts once per kind. Rank by matching fields (at least two), confirmation,
authority, freshness, net votes capped at two and evidence IDs. Revision must
match. Inspect `withheld` for conflicts before approving a replacement.

Set `ranking_version="fixed-v1"` or disable feedback to restore fixed order.
Both retain administrative vetoes. Call `suppress` to clear events and show
a reason while evidence remains readable. Call `remove` to retire it and
hide the decision too. Both keep a local veto by ID until the replay ends.

## Verify a live batch correction

Follow `test_live_outcome` for one author's [error hint](../error_recall/)
and [private lesson](../auto_learning/). Save the decision through
[Admin](../memory_admin/) with the hint, failure, retry, source and any
initial verdict IDs as evidence. After separate review, pin the finding ID and version,
lesson fingerprint and hint reference in `Advice.finding`.

Admin source controls cover the IDs saved with the finding. Append a later
verdict to the signal's evidence without editing the finding. Its published
reader grants and exact text govern its use. Revoke those grants to hide it.

Pass `Live(admin, token, runner, approved)` to `Replay`. Register
`admin.stores["feedback"] = Store(replay.feedback)`. Give `Replay.outcome`
the selected hint, advice, retry key and the same two flags as `Recall.outcome`.
Opt in with `enabled=True`. Confirmation requires a changed action, independent
verification and a matching verdict. Silence records nothing.

Both rankings recheck the finding, approval and lesson. Pause and opt-out
hide decisions and counts. Keep the admin ledger outside content restores.
After deletion or restore, run `admin.audit(operator, retry=True)` before
serving and check the active and feedback stores for remaining copies.
