# Local Loom replay

This optional run leaves the [release matrix](MATRIX.md) open and unchanged.
It tests discovery and literal lookup on the 138 offline files (2,524 bytes).
All other evidence stays separate, including the two controls below.

## Reproduce

From the repository root on Linux x86-64, install Git and uv. Setup needs
downloads. Use a fresh checkout of [Loom 1.4.1](https://github.com/ClickHouse/loom/tree/8b39da867e4d47e8aa159c38d716a8bdaf17ac18)
and both matrix Python environments.

```sh
(cd connectors && uv sync --locked --all-extras)
(cd clients/python && uv sync --locked)
export LOOM_CHECKOUT="$(mktemp -d)/loom"
git init -q "$LOOM_CHECKOUT"
git -C "$LOOM_CHECKOUT" fetch --depth 1 https://github.com/ClickHouse/loom.git 8b39da867e4d47e8aa159c38d716a8bdaf17ac18
(
  cd "$LOOM_CHECKOUT" &&
  git checkout --detach 8b39da867e4d47e8aa159c38d716a8bdaf17ac18 &&
  uv sync --frozen --extra code --extra lemma --no-install-project --python 3.13.17 &&
  uv pip install chdb-core==26.12.0 pandas==3.1.2 pyarrow==27.0.0 \
    python-dateutil==4.0.0 tzdata==2026.6 &&
  uv pip check
)
p=examples/software-factory/parity
connectors/.venv/bin/python -m pytest -q "$p/test_loom.py"
connectors/.venv/bin/python "$p/run_loom.py" "$LOOM_CHECKOUT" >loom.json
```

The test checks the observed failures and skips without `LOOM_CHECKOUT`.
The last command returns **1** for any failed row or control, 2 for open
evidence alone. Check for a complete JSON report before interpreting the exit.
Inspect `rows` by matrix key and `observations` by path for listing count,
HTTP codes, hit counts, read status and both readers' exact line/window checks.
Each reader's `partial_reason` records Loom's search warning as `unmapped_lines`,
`other` for any other partial search, or `null` when Loom did not flag one.

Each offline run verifies Git blobs against `fixtures(False)`, starts an
authenticated loopback server and calls Loom's CLI backfill in the process
owning the temporary chDB store. No external accounts, LLM or embedding
pass. The embedding setting is a placeholder. One worker indexes each
fresh mirror. Serial HTTP calls reuse the server and retry 429s up to five
times. JSON includes retry counts, backfill seconds and elapsed seconds
including startup and cleanup. Ongoing costs and throughput are unknown.
Run one replay at a time. One concurrent fault-injection run observed
194 passes and 82 failures before the injected check. The cause is unknown.
The test flags count changes instead of accepting a lower total.

## Observations

| Offline task | Loom | fyrr full and reader-only, each |
| --- | ---: | ---: |
| Path discovery | 137/138 | 138/138 |
| Literal and revision-checked excerpt for both readers | 59/138 | 138/138 |

These tasks have different interfaces. The [matrix baseline](MATRIX.md#frozen-inputs-and-integrations)
checks GitHub path admission and one document hit with a verified passage.
Loom lists indexed files once with `code.files` (`**/*`, limit 500). Only
`a.unknown` was missing. Both viewers call literal `code.grep` for `Needle`
with path prefix and glob set to the path, two hits, no bodies or lessons.
Even on a miss, each calls `code.read` on all fixture lines with the Git
commit pinned. Require one exact physical line and one complete identical
window within 512 characters, both at the fresh revision.

Of 138 paths, 59 met both checks and 73 had no hits and an unavailable read.
Four had no hits despite complete reads (`a.prisma`, `a.fbs`, `CMakeLists.txt`,
`a.cmake`). On all four, [Loom warned](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/server/code/app/grep.py#L2127-L2131)
that some indexed chunks could not be mapped to exact source lines.
`A.java` carried the same warning and passed because both the returned
line and window were exact. The warning alone does not change the score.
The notebook hit used a cell line and its read was unavailable.
`a.unknown` had no hit and read returned 422. Both viewers agreed.
Of 134 files shorter than 40 stripped characters, 56 passed. Three of
the other four passed. The [40-character floor](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/server/code/domain/extract/chunker.py#L771)
applies to fallback chunks. [Blob reads](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/server/code/app/read.py#L261)
require chunks and exclude notebooks.

Of 1,118 Loom rows, 196 passed, 80 failed and three shared tasks are partial
(`files`, `grep.literal`, `read` lack broader glob, branch and budget cases).
The matrix marks 119 structural rows unavailable. The remaining 720 are
untested, including held-out paths, freshness, graph, memory and clients.
All 59 Engram rows are untested. No overall ranking follows.

## Non-scoring controls

Both private mirrors use the same path and literal. The original 23-character
text failed for the permitted viewer (zero hits, read unavailable). Two
403s alone cannot establish protection of retrievable content. The separate
46-character diagnostic adds synthetic text and returned one exact hit and
a complete pinned read. For each mirror, both denied responses matched the
entire expected 403 JSON, including the echoed principal and namespace,
with no file path, text, revision or additional fields. This checks only
those two operations. The diagnostic cannot repair the original failure.
