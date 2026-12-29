# How much source work does a burst of workers save?

From the repository root, use Python 3.11+ and a full `fyrr` on PATH.
The replay uses temporary local storage and loopback HTTP. It needs no
provider account. Allow about 20 seconds.

```sh
mkdir -p target
python3 examples/software-factory/load/replay.py > target/factory-load.json
```

Look at `mixed.rows` for batches of 1, 5 and 30 workers. Each row compares
fyrr with a maintained export and a cached native connector. Expect two
`miss` verdicts per row. The writer, reader, elapsed times and storage
diagnostics are real. The two in-memory baselines and upstream responses
are simulated with no network latency. These times describe this fixture
only. A failed publication, forbidden hit or timeout stops the replay.
Check the binary and stderr before retrying.

## Workload

Each batch starts empty. Workers on one job share one key or use up to five
fixed keys with different group memberships. A human uses a separate key.
Each wave admits at most 31 callers for 30 seconds. Only identical queries
for the same key in that wave share a lookup, at most six in flight.

1. Import a common decision and one private option per group.
2. Poll for changes and check permissions again. Reuse unchanged content.
3. Move the decision and revoke the first key's private group. Restart the
   writer with the new grants and publish the edit. The reader stays live.
   Every wave waits for publication and uses strong reads. During this update
   one worker's CI check gets HTTP 429 with `Retry-After: 2`. The replay holds
   its single retry until at least two seconds have passed and all other
   callers have finished. Check `content_updates.progress` for workers who
   verified evidence before the retry and `human_during_backoff` for the human.

All arms have 40 REST requests and the same CI trace. Each poll costs one
permission check and one content page. The export and fyrr use bulk pages.
The native connector prefetches one page per active key and replaces its
cached answers when grants and content change together.

## Scoring

Each worker has two tasks per wave. Verify the decision and the private
option by exact ID and text. A revoked option counts as a miss. Any missing
or stale authorized answer fails quality. The human contributes costs only.
Latency starts before refresh and includes any retry. Percentiles use
verified tasks. Throughput divides verified tasks by total elapsed minutes.

Charge one unit per upstream attempt, HTTP query, measured object-store
operation, export row written, cache page written or local lookup. Divide
all units including setup and misses by accepted tasks. `break_even` is the
first tested size with full quality and cost per accepted task no higher
than the baseline. `not_reached` means no such sample. The 10× test divides
baseline source requests after cold start by fyrr's over the same waves.
Both arms must pass quality. A zero denominator gives `unavailable`.
