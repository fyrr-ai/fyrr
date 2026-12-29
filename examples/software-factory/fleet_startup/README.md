# Does sharing evidence references save work? (needs v0.3.0)

Compare a fresh search with [reference reuse](../refs/README.md) for
1, 5 and 30 workers. From the repository root with uv and the full
`fyrr` on PATH, run

```sh
mkdir -p target
cd clients/python
uv sync --locked
uv run --locked python ../../examples/software-factory/fleet_startup/replay.py > ../../target/fleet-startup.json
```

Allow about 20 seconds. Each search arm starts its own local writer,
reader and empty file store. With the CI layout (`full/fyrr` on PATH),
the replay starts the sibling `reader/fyrr` when available. Otherwise the
full binary serves both roles. No provider account is needed.

## Read the report

Open `mixed.rows` for up to five groups or `identical.rows` for one shared
key. The human always has a separate key. Each arm uses the
[load replay's workload, limits and scoring](../load/README.md).
The maintained export, native prefetch and upstream responses are simulated.
HTTP calls, storage operations and timings for both search arms are measured.

- `fresh` starts a new lookup per key in every wave. `reuse` keeps one
  handoff per job and key. Only identical calls within a wave share a result.
- Both wait for each permission check and any publication. The runner checks
  the returned IDs against that wave's grants and scores the exact text.
  The CI retry waits at least two seconds while other callers proceed.
- Under `reuse.phases`, inspect `references`. Expect one original search
  per key on import and one strong batch fetch per key on idle sync.
  Moving the decision and revoking a membership invalidate the saved batches.
  Each rejected fetch costs another search. The revoked option counts as a miss.
- `comparisons` tests 10× fewer repeated source requests against each
  alternative. Expect `miss` even with correct answers. A fetch still costs
  an HTTP call, and reusing a reference saves no upstream permission checks.
  A zero denominator gives `unavailable`.

If a publication fails, a forbidden ID appears, the reader refuses admission
or a wave exceeds 30 seconds, the run stops. Check stderr and the binaries
before rerunning. The replay never changes keys to retry a request.
