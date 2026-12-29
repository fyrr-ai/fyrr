# Context coverage by task

**Release blocked.** On 2026-12-29 the GitHub path filter accepted 31 of 141
eligible paths. All 141 samples were searchable when supplied directly, including
the 110 skipped paths. No end-to-end code or memory parity claim follows.

## Reproduce from the repository root

Install ripgrep. The commands use the full binary in `target/debug/fyrr`.
To use another full build, set `FYRR_BINARY` to its absolute path first.
The runner downloads three public files. Omit `--held-out` for offline replay
with those text checks left untested.

```sh
export FYRR_BINARY="${FYRR_BINARY:-$PWD/target/debug/fyrr}"
mkdir -p target
(cd connectors && uv sync --locked --all-extras)
connectors/.venv/bin/python examples/software-factory/parity/run_matrix.py --binary "$FYRR_BINARY" --held-out > target/matrix.json
(cd connectors && uv run --locked --all-extras pytest ../examples/software-factory/parity)
```

Expect exit 1 for a failed row, 2 for open evidence alone, 0 only for all
passed. Missing rows invalidate the run. Inspect `rows` in the JSON artifact
by arm/path/capability or arm/client/task. Each entry gives the owner issue
number, failure example, status and metrics. The frozen run had 317 passed,
110 failed, 2,664 untested and 357 unavailable rows. A missing grant or
indexer cannot earn credit. Any disclosure blocks release.

## Frozen inputs and integrations

- [fyrr full](https://github.com/fyrr-ai/fyrr/tree/00e01e6b9de00d934dc011156ed4538722e33739)
  reports 0.2.1. Python 3.13.15, ripgrep 16.0.0, single runner, cold disposable
  namespace, two synthetic keys, no model. The JSON records versions, binary
  digest, input bytes and elapsed seconds for setup, native lookup, publication
  including startup, and reads. Ongoing costs remain unknown.
- [Loom code index](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/code-index/overview.md),
  [operations](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/code-index/operations.md)
  and [handoffs](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/plans-and-handoffs.md)
  at the 2026-12-29 commit. Target coding MCP, fast and listed compiler tiers,
  SQL statements, Python/shell/host islands, PR history, graph and coverage,
  recording and briefs. Claude Code and Codex plugins 1.2.839, Gemini extension 1.4.1.
- [Engram study](https://engineering.atlassian.com/blog/engram-memory-for-coding-agents)
  (2026-12-17) and [EAP plugin](https://github.com/atlassian-labs/atlassian-agent-plugins-beta/blob/d1356c9b621901ae4564c0fc712f5211a89a6043/docs/plugins/memory/README.md)
  0.1.1 (2026-12-09), TWG 1.3.7 upload and recall on connected GitHub or
  Bitbucket. Gemini automation is unconfirmed. Both alternatives and all
  live clients are disabled and untested. Target Claude Code 2.1.358,
  Codex 0.180.0 and Gemini CLI 0.74.1. No vendor scores enter the matrix.

## What counts

[Languages](languages.tsv) expands each path and edge independently. The
compiler column describes Loom. A dash in edges means text only. Source
samples test literal visibility. [Held-out inputs](held_out.tsv) pin whole-file
SHA-256 and one six-line window starting at the labelled declaration per repo.
Count only these files. Full-tree scale and partial parses remain unknown.
Discovery calls the GitHub predicate with code and prose enabled. Native
fixed-string line lookup runs first. Both readers must find the same literal
in the path filter and fetch the revision-checked excerpt (two hits, 512
characters, lexical only). One private duplicate tests search and fetch denial.

For syntax require qualified definition, signature, kind and exact original
UTF-8 range. The notebook control checks Python AST definition and use spans
independently of resolution. For each edge require a labelled target and a
same-name decoy. Reject false exact edges. Change only the import and reject
stale dependent results. Precision and recall are [correct, returned] and
[correct, expected]. Unknown counts missing labels. Null and zero denominators
mean unmeasured. Unsupported text-only structure stays unavailable.

[Tasks](tasks.tsv) splits every capability into a separate check. Reproduce
the named counterexample and require the opposite observed outcome with
independent evidence. Client rows run on each client, including both other
resume destinations. Planning, scheduling and execution are outside scope.
Revision integrity, removal, feedback and combined answers remain untested.

For paired acceptance keep Git history, CI, exports and native resume. Freeze
grants, revisions, tools, model and budget per assignment. Rotate arms, split
cold and warm, hide answers, and charge setup, maintenance, retries, review
and abandoned jobs. Count calls through verified correction or 20 calls or
10 minutes, whichever comes first. Separate delivered, used and verified
evidence. Report repeated investigation per accepted change and accepted
changes per hour separately. Neither the 10× hypothesis nor throughput has
been tested here.
