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

Expect one passing test. It writes synthetic documents to a private
namespace and runs the same lookup with two reader keys. The repository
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
