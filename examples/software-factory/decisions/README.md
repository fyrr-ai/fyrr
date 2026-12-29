# Recheck a decision before reusing it

A rejected retry can become safe after a refactor. Keep a stable topic such
as `retry` and resolve it against the current checkout and the reader's
access each time. The result is advice. It never blocks an operation.

## Run locally

Needs v0.3.0. From the repository root with Git, uv and the full `fyrr`
binary on `PATH`, run the [example test](../../../clients/python/tests/test_factory_decisions.py).

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_decisions.py
```

Expect `1 passed`. The test uses a temporary Git repository, a local writer,
a reader and two worker identities. Only one can read the original check.
After that grant is removed, even that worker loses the advice.

## Review and reuse

Run [Decisions](reviewed.py) inside the trusted source owner's process.
Use a closed namespace per repository with a single trusted API writer.
Reserve `review/` IDs for the owner. Bind each authenticated worker to its
own reader client. Never accept a caller's choice of identity, client,
authoritative documents or checkout state.

1. Keep experiments private. For a handoff, grant only the named task
   collaborators access to the task note. Close the task by deleting it.
   Never add a task note to `authoritative`. List only published reviews,
   tests and maintained documents by `(source_id, root_id)`.
2. After merge, check the exact default branch revision, paths, symbols
   and check IDs. Write a fresh `Review` with the date, reason and condition
   for replacement. Label a proposal, confirmed outcome or inference.
   Cite the decision first and include **every** original source using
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
