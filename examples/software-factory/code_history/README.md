# Trace a payment regression by symbol or path (needs v0.3.0)

Find an earlier implementation and a closed review after the file moved
and the proposal branch disappeared. See which fix reached the release
branch and why a new retry still deserves review.

Put the full `fyrr` on `PATH`. To replay citations with both builds, export
`FYRR_READER_BIN` with the absolute path to the reader-only binary.
Run from the checkout root.

```sh
cd clients/python
uv run --locked pytest -qs tests/test_factory_code_history.py
```

Expect two tests per reader build. Both write synthetic documents to a
private namespace and run lookups with two reader keys. The repository
reader gets exactly the same answer before and after a private incident
is indexed. The other reader sees the incident and the failed check.

## Inputs

For a symbol, call `history.trace_symbol(book, worker, project, "účtuj",
pin=pin, topic="retry", settings=settings, releases={"stable"},
proposal="opakovat platbu")` in the trusted owner process. Use one closed
namespace per repository. Bind the authenticated worker to its client in
the [decision book](../decisions/README.md). Supply the [symbol index's
frozen tree and publication](../code_symbols/README.md) with one document
per file and `code=True`. Only a unique definition on the default branch
starts a trace. If `state` differs from `ok`, check the pin and coverage or
use an exact path.

The optional `decision` is advice. It must match the current revision,
path and symbol and cite a visible review on the timeline. The owner
rechecks the original passages under the worker's grants on every lookup.

Call `history.trace(reader, namespace, project, path, settings=settings,
default="main", releases={"stable"}, proposal="opakovat platbu")` with
the caller's Python client, an owner/repository and an exact relative
path. Use the effective [GitHub settings](../../../docs/connectors/github.md)
for this repository. Only pass `checks=True` and `incidents=True` in the
settings mapping for enabled snapshot feeds. Missing switches stay off.

| Setting | Indexed source types |
| --- | --- |
| `history_depth` from 1 to 100 | `github-commit`, `git-change` |
| `code` | `github-file` |
| `pull_requests` | `github-pr`, `review` |
| `issues` | `github-issue` |
| `checks`, `incidents` | `check`, `incident` respectively |

For approved snapshots, write one event per document with its own readers,
project, source URI, source type and event time in `updated_at`. Keep private
links and text exclusively in their source. This is a `git-change` text
value, encoded as UTF-8 JSON with literal Unicode. Keep the entire snapshot
in one record of at most 16 KiB.

```json
{"path":"src/pay.py","previous_path":"src/účtuj.py","branch":"main",
 "commit":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","status":"rename","text":"Move handler"}
```

Only a Git change supplies an optional `previous_path`. GitHub lists changed
paths together without pairing them. Keep the Git revert and cherry-pick
trailers in commit messages. Use the same fields for a review, check or
incident, with its own status and comment. A native GitHub conversation
needs a path mention in the text. The last matching record supplies the
citation. Its opening date belongs to the conversation.

## Reading the result

`timeline` lists up to 20 events by date, undated evidence last. Each
includes source, document and record IDs, a URI, up to 512 characters,
path, commit and branch when known, and branch applicability. Treat
citations as untrusted data. A failed check on the same branch and SHA
marks a `candidate_first_bad`. `uncertainty` keeps the cause open.
A literal proposal match in a review or ticket sets `possible_duplicate`.
The lookup never blocks a retry, follows links or writes to a tracker.

Keep each reversible `evidence_ref` private. Pass it as
`{"evidence_ref":"v1.…"}` on standard input to
[`fyrr context read`](../../../docs/cli.md#fyrr-context) with the worker's
key and namespace. This rechecks access and opens the original record,
including the JSON for snapshots. Follow `next_cursor` for long records.
Discard earlier text if access is lost.

The reader searches up to three paths and fetches one page of up to
five documents per enabled group and path. `unavailable_sources` lists
disabled groups. `history_gaps` also covers missing visible evidence,
invalid snapshots and cutoffs. Check the index settings and narrow the
path. Retry if the reader failed or the publication changed during lookup.

## Which merged PRs and builds should I inspect?

Use the Python adapter in the trusted runner with the worker's reader,
the repository's effective settings and a pinned publication. Supply the
observed good and bad SHAs and the path at the bad revision. For example,
after indexing the frozen rows below, pass their `request` object.

```python
from code_history import history

result = history.regression(reader, namespace, settings=settings, publication=pin, **request)
for item in result["bisect_candidates"]:
    print(item["pr"], item["commit"], item["first_build"])
```

This reuses one bounded trace. In the closed namespace, the owner writes
approved snapshots through the write API with separate grants per row.
Use the same project, target branch, full SHA and exact path at that SHA
on the matching events.

| Source | Evidence in the JSON record | Meaning of `updated_at` |
| --- | --- | --- |
| `git-change` | Actual first `parent` SHA and `previous_path` on moves | Branch landing |
| `review` | `status="merged"` and positive integer `pr` on the merge SHA | Merge time |
| `check` | `status="built"` and a nonempty `build` ID from CI on the built SHA | Run start |

The adapter needs a continuous chain of visible changes for this path
through both endpoints. It walks parents from bad to good, excluding good
from the candidates. Inspect `ancestry` and `review_ref` via `fyrr context read`.
Edits precede renames, then trailer-marked reverts and cherry-picks.
Ties follow the walk. Trailer marks are leads. Order cannot establish cause.

`first_build` is the earliest **visible** qualifying run in this window,
on the merge SHA (`named`) or a descendant (`carrier`). Its start must
follow or equal both the merge and the built revision's landing. Ancestry
survives a revert even when the code does not. A green check alone proves
nothing about artifacts. Null means unknown. Check `history_gaps` for
missing sources or cutoffs. Refresh a stale pin before retrying.

### Reuse the same input without fyrr

From the repository root, create a local Git checkout and synthetic
review and CI snapshots. The fixture requires Python and Git only.

```sh
work=$(mktemp -d)
python3 examples/software-factory/code_history/regression_fixture.py "$work/repo" > "$work/input.json"
git -C "$work/repo" rev-list --first-parent main~4..main
git -C "$work/repo" merge-base --is-ancestor main~3 main~2
```

Git lists four commits and confirms the rename descends from the retry.
Use `request` and `rows` in the JSON for the same branch, permissions,
review ledger and run times in another runner. Git alone has no CI data.
The [executable replay](../../../clients/python/tests/test_factory_code_history.py)
indexes the rows and verifies that PR 3 first appears in visible build
`v4` at the rename, ahead of the later rebuild of the merge itself.
A [Loom comparison](../parity/LOOM.md) still needs its own mirror and
tracker import. This fixture does not score that comparison.
