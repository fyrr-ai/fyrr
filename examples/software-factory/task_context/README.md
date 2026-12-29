# One reply for a task (needs v0.3.0)

Give a worker the relevant code, prior decisions and active work within one
UTF-8 byte limit. The [payment retry replay](../../../clients/python/tests/test_factory_task_context.py)
compares one request with three separate requests for each of two workers
and a reviewer. From the repository root with the full `fyrr` on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_task_context.py
```

Expect one passing test and two sets of counts. Each identity gets 6144
bytes in total. Input and output estimate one token per four bytes, rounded
up per HTTP request body and per delivered JSON reply. Storage counts use
reader telemetry after warmup. Published fixtures exercise composition.
The compiler and missing integrations appear in `gaps`.

## Connect a trusted runner

Keep one [Run](__init__.py) per identity and task outside the sandbox.
Serialize calls. Give it a dedicated reader `Client` with `max_retries=0`
and a closed namespace. Publish one write API row per record. Use `project`
for the repo, string attributes `task_key`, `rev_group`, `kind`, `topic` and
`stance`, integer `expires_at` (Unix seconds) and boolean `approved`.
Use `kind="code"` for exact code and `kind="lesson"` for reviewed lessons.
Different stances on the same nonempty topic signal disagreement.

- `assignment(request)` must verify the caller and task before and after the
  read. Return a fresh `Scope` with authorized revision groups and relevant
  root IDs per enabled source, or `None` to deny. Select up to 32 distinct
  roots locally using the stage and optional repo, ref, revision, change,
  error, role and question. Omit disabled sources. Use `None` for a missing
  tier and an empty tuple for a completed lookup with no matches.
- `live(client, request, hit)` must confirm current grants, version and all
  underlying evidence for that identity. Return exactly `True` to release,
  `False` to withhold or `None` on outage. Treat all text as untrusted data.
- Call `run.read(Request("payment-retry"), budget_bytes=6144)`. Send the
  returned bytes unchanged. The minimum budget is 128 bytes. Proactive
  stages are `startup`, `first_failure`, `relevant_change`, `compaction`,
  `handoff` and `review`. Use `proactive=False` for on-demand delivery only.
  A manual question or `stage="manual"` bypasses repeat suppression.

Check `status` and `gaps`. An `empty` answer has no new visible items.
For `stale` or `unavailable`, refresh the source or restore access.
A `partial` answer with `more` can end mid-record. Request full detail
explicitly with the same task, a larger budget and `evidence_ref` from the
item. The runner rechecks the published record and live grants on every read.
