# Recheck a decision before reusing it

A rejected retry can become safe after a refactor. Keep a stable topic such
as `retry` and resolve it against the current checkout and the reader's
access each time. The result is advice. It never blocks an operation.

## Run locally

Needs v0.3.0. Put the full `fyrr` on `PATH` and set `FYRR_READER_BIN`
to the absolute path of the reader-only binary. The CI layout finds
`reader/fyrr` beside `full/fyrr` automatically. With Git and uv, run the
[example test](../../../clients/python/tests/test_factory_decisions.py) from the repository root.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_decisions.py
```

Expect `1 passed`. The test starts a local writer and reader and replays
one `v1.` check reference through [Handoff](../refs/) and `fyrr context read`.
With only the full binary available, it tests that CLI alone.

| Temporary Git repository and published sources | Ann's CLI result | Decision lookup for Ann |
| --- | --- | --- |
| Unchanged experiment or merge without approval | `ok` | No advice |
| Owner approves the review and withdraws the finding | `ok` | Reviewed passages |
| Revert and contradictory check | `changed` | No old advice, then conflict and replacement after review |
| Grant revoked or check deleted | `unavailable` | No advice |

Bob always gets `unavailable` for this check. Neither worker receives
text from a changed or unavailable reference.

## Review and reuse

Run [Decisions](reviewed.py) inside the trusted source owner's process.
Use a closed namespace per repository with a single trusted API writer.
Reserve `review/` IDs for the owner. Bind each authenticated worker to its
own reader client. Never accept a caller's choice of identity, client,
authoritative documents or checkout state.

1. Use [TaskMemory](../task_memory/) in a separate closed namespace.
   Name collaborators explicitly. Save the check handle with `remember`
   and keep its exact window in the runner. On `recall`, use the handle
   to select that window. Withdraw the finding when the task closes.
   Never cite the note itself or copy its text into a review.
2. After merge, check the exact default branch revision, paths, symbols
   and check IDs. Write a fresh `Review` with the date, reason and condition
   for replacement. Label a proposal, confirmed outcome or inference.
   Put published reviews and maintained documents in `authoritative`
   and checks in `supporting`, keyed by `(source_id, root_id)`.
   Cite an authoritative decision first and include **every** original source using
   [record windows](../../../docs/mcp-tools.md#read-around-a-hit).
3. Call `promote` with explicit approval and individual readers. It checks
   every passage for the owner and each reader. If anyone lacks access,
   narrow the audience or review a separately published explanation that
   leaves out restricted facts. Never just drop a citation.
4. Save the topic. Call `lookup` with fresh checkout data on every use.
   It reads the private review and fetches the worker's passages at the
   same publication. A mismatch, deletion or lost grant returns no advice.
   On a read error, retry the lookup. Never fall back to saved text.
5. The owner can replace the topic to correct it, cite both sides with
   `relation="conflict"`, mark a replacement `"supersedes"`, or call
   `withdraw`. A merge, cherry-pick or frequent mention never promotes a note.

The review and its audience must fit one 16 KiB record as UTF-8 JSON.
The cited passages must fit one fetch page of up to five distinct
documents and 64 KiB of text.
