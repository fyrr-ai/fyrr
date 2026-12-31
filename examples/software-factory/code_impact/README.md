# Which tests could a helper change affect?

Run from the repository root with a full `fyrr` on PATH (needs v0.3.0).
Set `FYRR_READER_BIN` to the reader-only binary to check both builds.
The HTTP test starts a temporary local deployment. If startup fails, check
that `fyrr --version` works and the binary includes the writer.

```sh
(cd connectors && uv sync --locked --all-extras)
cd clients/python
uv run --locked pytest -qs ../../examples/software-factory/code_impact tests/test_factory_code_impact.py
```

The example finds both callers of `service::retry` and follows an alias to
`app::start`. The printed tuples give average precision over distinct files,
misses, false positives and UTF-8 excerpt bytes including repeated hops.
They exclude metadata and handles. The baselines use lexical search for
`retry` and fixed-string grep for `service::retry` on the same fixture.

## Ask for tests in the runner

The agent sends a [task request](../task_context/README.md). In the trusted
runner, call [tests_for](selection.py) with the worker's read-only client
and the runner's assignment lookup. The [HTTP test](../../../clients/python/tests/test_factory_code_impact.py)
shows the complete setup for two readers.

```python
from code_impact.selection import tests_for
from task_context import Request

request = Request("payment-retry", change="retry-policy", stage="manual")
reply = tests_for(client, request, assigned, budget_bytes=6144)
```

`assigned(client, request)` checks the task and approved change before the
read and again before delivery. Return `None` to deny. Otherwise return
an immutable `ApprovedChange` snapshot with current project stamps, indexes,
a symbol, site or changed files, and only the test targets and evidence
links approved for this worker. Replace the snapshot on any change.
Keep the inputs and credentials outside the sandbox.

Use a closed namespace with one to five distinct write API roots, one
record each. Map each (project, path) to its root ID and indexed bytes.
Use a dedicated client with `max_retries=0`. One strong `fetch` checks the
same publication for every hop. All visible records must fit on one page
(up to 64 KiB of content in total). A partial page returns `unavailable`.
A missing grant removes the path. Changed bytes require a fresh index.
If a visible file lacks an index, the reply keeps the other paths and
reports `incomplete_index` and `unknown_coverage`.

The JSON reply groups complete evidence paths by test target. Read the
coverage on **each** path. A file can have one measured definition and
another with unknown coverage. Any gap leaves overall coverage unknown.
The byte limit includes metadata and handles. At 256 bytes the example
returns `truncated` with no test. Even a gap-free answer is advisory.
Never skip required checks on this evidence.

For `retry-policy`, the result names `tests/test_factory_code_impact.py`.
The call at `bridge.rs:1` reaches `service::retry`. The call at `app.rs:2`
uses `rerun` for `bridge::forward`. The excerpt shows the Rust entry point.
The runner maps it to the pytest module and owns test execution.
Reopen the path and entry point under the same identity with
`fyrr context read`. Repeat selection before reuse, since access to a
single endpoint says nothing about the intermediate hop.

## Reproduce the comparison

The five [fixture sources](test_impact.py) match the inputs at
`8bbb24b4f5506479a1165d44fce9da381ce18b68`. The three
[chain](../code_scip/fixtures/chain) crates use rust-analyzer SCIP.
The other two packages have fixture-supplied references. The HTTP test
parses all five with the pinned Rust grammar. From the repository root,
export the exact source input separately from the scoring code.

```sh
cd examples/software-factory
python3 - <<'PY'
import json
from hashlib import sha256
from code_impact.test_impact import Build

files = {r.root_id: r.data.decode() for r in Build().records.values()}
data = json.dumps(files, sort_keys=True).encode()
assert sha256(data).hexdigest() == "0fd2ba86a0fbb9e1a44d32b1bb3c9e8f50c9fc226f5d4faab5ccd8088ef2d186"
print(data.decode())
PY
```

For a separate Loom run, use one repository per filename stem on `main`.
Give both readers all files, then withdraw only the first reader's access
to `bridge.rs`. Ask for tests affected by `service::retry` with a 6144-byte
limit. Supply the same suite mapping for all methods. Map `app.rs` to the
impact module and `unrelated.rs` to `tests/test_factory_code_publication.py`.
Keep expected results outside the input. On the full grant, qualified
grep finds neither suite and lexical search finds only the unrelated one.
This comparison does not measure Loom.

## Inspect all affected code

Use [Build.run](test_impact.py) as a runner adapter. Supply [impact](__init__.py)
with fresh [SCIP inputs](../code_scip/README.md), current file grants and
reader records for the exact indexed bytes. Choose a project and SCIP symbol,
a definition site, approved files or a revision range with a trusted diff.
Each request visits up to 100 roots and follows up to 100 edges and links
in total, at most eight hops deep. Inspect `gaps` before relying on either view.
For changed files, callable definitions come first and local bindings are skipped.
`unresolved_calls` means some visible calls have no confirmed target, so the
caller list may be incomplete.

- `pre_edit` cites definitions and runner-linked constraints and decisions.
- `post_edit` explains incoming uses and lists test targets with excerpts.
  Supply import sites, test definitions and independent evidence links.
  Only a measured hit on the exact source site and test with matching source
  revision and build ID establishes coverage. A passing check alone leaves it unknown.

Reauthorize each `evidence_ref` before reading its window. The runner owns
execution, review and acceptance.

## Replay the evidence

From the repository root, run `scripts/eval-retrieval --binary "$(command -v fyrr)"`
with a full binary on PATH. The replay starts a local writer and reader and
checks the exact text returned by `fyrr context read` for both views. It
removes one caller's access to the bridge and checks that the saved references
return `unavailable` for that caller while the other can still read them.
It repeats with a reader-only binary at `../reader/fyrr` relative to the full
binary's directory, or at `FYRR_READER_BIN` if set.

[The two pytest rows](python-client.txt) come from `67-python-client.log` in
[quick shard 1 of CI run 52589724297](https://github.com/fyrr-ai/fyrr/actions/runs/52589724297).
The fixture maps `app::start` to the impact test module and the unrelated
caller to a control module. The log verifies which modules ran and passed.
It contains no coverage data. The replay supplies a synthetic span hit and
checks that changing either the run ID or the source revision leaves coverage
unknown.
