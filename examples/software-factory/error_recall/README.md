# Show reviewed fixes after a failed check (needs v0.3.0)

A trusted runner can offer up to three earlier fixes when a check fails.
Workers can ignore them, change the implementation or retry the same check.
Only an independent check can confirm the result.

## Try the paired replay

From the repository root with the full `fyrr` binary on `PATH` and uv installed,
run the following command. The tests start a private local writer and reader.

```sh
cd clients/python
uv run --locked pytest -qs tests/test_factory_error_recall.py
```

Expect two passing tests. The [replay](../../../clients/python/tests/test_factory_error_recall.py)
uses the [frozen batch workload](../eval/PROTOCOL.md) with six failure cases.
It counts calls from the first confirmed failure through a passing check
or two tries. A lookup costs one call, including an approval miss. Each
edit and check costs two calls together. The known fix saves one call.
Each other case costs one extra call. The worker is synthetic. These numbers
measure only this fixture. Separate compatibility checks reopen all three
references with the full CLI and its reader-only sibling when installed
in the CI layout.

## Publish and approve a fix

Use a private namespace with document readers and a trusted publisher.
Use [scope_id](__init__.py) as the document ID for a repository, check ID,
category (`capacity`, `timeout` or `assertion`) and optional path and symbol.
An absent path or symbol matches only another absence. For additional fixes
append a numeric suffix such as `.1` or `.2` to that ID. Replace the same
document on correction. Publish one JSON record per fix, up to 2,048 characters.

```json
{"revision":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fix":"batch=4","applies_when":"Batch exceeds capacity","next_check":"Run the batch check"}
```

Here `revision` is the applicable Git revision. After reviewing the source and
verifying each fix, store a private [Batch](../refs/factory_refs.py) under
`approved[scope_id(...)]` in preference order. Save the publication ID, the
tuple of `Location(namespace, "_api", document_id, record_id, revision, 0).encode()`
tokens and the tuple of complete record lengths in Unicode codepoints.
Use the **reader's record revision** in each token. Remove withdrawn approvals
immediately. Never take approval from the note or automatically approve a
fetched revision.

## Call from the scheduler

With `examples/software-factory` on the Python import path and `fyrr-client`
installed, create one `error_recall.Recall(store, principal, reader_url, namespace)`
per serial run. After [run_check](../recovery/README.md), call
`lookup(job, error_category, api_key=worker_key, approved=approved, path=path, symbol=symbol)`
on that instance. Supply the current job, assignment, approved identifiers and
worker credentials from the scheduler. Never classify logs or use worker text.

Only a matching unexpired failed exit can trigger a read. The runner takes
the first three references from the batch (at most five) and checks their
exact windows in one strong fetch as the worker. Unrelated publications
leave unchanged windows valid. Strong reads cover published changes only.
For live permissions pass the [source grant check](../refs/README.md) as
`live=` to `Recall`. An unavailable grant check withholds all hints.

Each suggestion includes `advisory_only: true`, the fix, conditions, next
check, source and root IDs, record revision and a private `v1.` evidence
reference. The runner can pass the `evidence_ref` to `fyrr context read`
under the same identity. The CLI checks published permissions only.
Treat text as data. Skip changed, inaccessible or inapplicable fixes.
No match or a timeout returns `[]`. Continue without retrying the lookup.
The instance remembers each repository, check, category, revision and attempt
in memory, including misses. A process restart clears that state.

Call `outcome(changed_action=changed, verified_fix=passed)` once per eligible
failure before the next one. Count a fix only after independent verification,
including fixes without hints. Export only `dataclasses.asdict(instance.counts)`.
Failures stay unresolved until verified.
