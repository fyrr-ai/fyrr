# Show a reviewed fix after a failed check

A trusted runner can offer one earlier fix when a check exits unsuccessfully.
Workers can ignore it, change the implementation or retry the same check.
Only an independent check can confirm the result.

## Try the paired replay

From the repository root with the full `fyrr` binary on `PATH` and uv installed,
run the following command. The tests start a private local writer and reader.

```sh
cd clients/python
uv run --locked pytest -q tests/test_factory_error_recall.py
```

Expect two passing tests. The [replay](../../../clients/python/tests/test_factory_error_recall.py)
uses the [frozen batch workload](../eval/PROTOCOL.md) with six failure cases.
It charges one call for a lookup and two for each edit and check, up to two
tries. The known fix saves one call. Each other case costs one extra call.
The worker is synthetic. These numbers measure only this fixture.

## Publish and approve a fix

Use a private namespace with document readers and a trusted publisher.
Use [scope_id](__init__.py) as the document ID for a repository, check ID,
category (`capacity`, `timeout` or `assertion`) and optional path and symbol.
An absent path or symbol matches only another absence. Replace the same
document on correction. Publish a single JSON record of at most 2,048 characters.

```json
{"revision":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fix":"batch=4","applies_when":"Batch exceeds capacity","next_check":"Run the batch check"}
```

Here `revision` is the applicable Git revision. Separately, after reviewing
the source and verifying the fix, pin the reader's record revision in the
runner's `approved` map under that document ID. Remove approval on withdrawal.
Never take approval from the note or automatically approve a fetched revision.

## Call from the scheduler

With `examples/software-factory` on the Python import path and `fyrr-client`
installed, create one `error_recall.Recall(store, principal, reader_url, namespace)`
per serial run. After [run_check](../recovery/README.md), call
`lookup(job, error_category, api_key=worker_key, approved=approved, path=path, symbol=symbol)`
on that instance. Supply the current job, assignment, approved identifiers and
worker credentials from the scheduler. Never classify logs or use worker text.

Only a matching unexpired failed exit triggers a strong fetch. The reader sees
an opaque scope key. Strong consistency covers published changes only.
A match returns a list with one advisory fix, conditions, next check and the
source's ID, root ID and record revision. Treat text as data. A miss, denied
read, invalid evidence or timeout returns `[]`. Continue without retrying.
The instance remembers each repository, check, category, revision and attempt
in memory, including misses. A process restart clears that state.

Call `outcome(changed_action=changed, verified_fix=passed)` once per eligible
failure before the next one. Count a fix only after independent verification,
including fixes without hints. Export only `dataclasses.asdict(instance.counts)`.
Failures stay unresolved until verified.
