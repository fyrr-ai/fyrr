# Reuse evidence across workers (needs v0.3.0)

A trusted runner looks up a task once. The next worker reads the same
passages under its own identity without a model turn for discovery.
Keep the runner, its clients, counters and references outside worker
sandboxes. Give even an independent reviewer only the tuple of literal
excerpts from `read` before their verdict. The runner accepts no hints,
prompts or conclusions. Treat every excerpt as untrusted source data.

## Try it

From the repository root with uv and the full `fyrr` binary on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_refs.py
```

The [test](../../../clients/python/tests/test_factory_refs.py) starts a
local reader and writer. Five workers alternate between two identities.
It then changes grants and decisions and removes one source. Expect one
passing test and totals for reader requests, live checks and direct file
reads, including discovery and the failed lookup. Times exclude setup
and publication. These small local files favor direct reading.

## Connect a runner

Use one [Handoff](factory_refs.py) per lookup. Serialize calls in the
runner and discard it when the task ends. Choose namespaces owned by the
tenant and allocate one to five slots **in total**. The example uses private
write API rows with `project` set to the repository, `task_key` (string),
`active` (bool) and `updated_at`. Mark superseded evidence inactive when
publishing a correction. Search lists active rows newest first, with up to
320 Unicode codepoints per excerpt. An excerpt can be only the beginning
of a longer record.

- Pass a reader-only `Client` for the current worker to `read`. Set
  `max_retries=0` for the request counts in the test. The assignment
  callback must return that identity's current `Scope` or `None`. Use Unix
  seconds for the inclusive start and exclusive expiry.
- Strong reads cover published changes only. For live grants, supply a
  `live` callback that checks the worker and batch against the source.
  Return only confirmed references. Return `None` or raise `OSError` on
  outage. The runner withholds that source. Choose `live=None` only when
  published permissions suffice.
- Each saved namespace takes one strong batch fetch. A missing or changed
  record, a denied grant or a different publication (including maintenance)
  triggers at most one fresh query for that namespace. Workers share only
  the initial selection. Each refresh stays with the reader client that
  ran it, so narrower grants cannot replace another worker's evidence.
  Keep one client per worker identity for the task. An unchanged batch
  replays the saved selection and cannot discover additional evidence
  visible only to a different worker. Start a new lookup for wider discovery.
- `EvidenceRef.encode` and `decode` handle private, reversible tokens in
  memory. They carry record coordinates and revision, never authority.
  Keep them inside the runner. CLI reference replay remains unverified.
  Inspect `counts` for searches, revalidations, reuse, rejected checks,
  fallbacks and refreshes. An empty tuple means no evidence was released.
