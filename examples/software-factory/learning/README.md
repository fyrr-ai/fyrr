# Does a lesson add anything to a confirmed failure?

Run the [offline replay](../../../clients/python/tests/test_factory_learning.py)
from the repository root with uv and the full `fyrr` binary on PATH. Needs v0.3.0.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_learning.py
```

Expect two passes. The local writer, reader and grants are real. The two
jobs, clock, worker, CI and prices are synthetic. A failure blocks rollout.

## Trust boundary

Use [Trial](lessons.py) inside a trusted runner with one closed namespace per
replay. Bind authenticated workers to their reader clients. Only the runner
holds the admin key and supplies the revision, time, approvals and reviews.
Extraction requires both `enabled=True` and per-job `approved=True`.
Only the exact compact UTF-8 check events (under 4 KiB) and revision-bound
source lines in `JOBS` qualify. No conversation, log or additional field qualifies.
The rule verifies the failed batch exceeded the source limit. It infers no cause.
An optional trusted local model may propose that statement from those two
inputs only. Declare no egress and a fixed price per call. Each call consumes
the shared model budget before inference, even on rejection. Isolate the
callback externally. Python does not enforce network isolation.

Only the runner can fetch stored candidates directly. The owner can use
`lookup`. An explicit `review` names a second reader for that exact lesson.
Each reuse requires both originals at the same publication as the private
record. A changed revision, missing grant, expiry or mismatch suppresses it.
On read errors stop the replay. Never reuse cached advice.

## Read the result

Every arm gets the source (S), checkout, requested batch and ordinary CI
state. One failure has already reached CI. With a confirmed event (E) or
lesson (L), the worker checks the bound before trying a known failed batch.
Charge one unit per source or event lookup and ten per CI attempt. Charge
each L arm two for extraction plus model spend, one for verification, two
for maintenance and one for retirement, even for an unused candidate.
`compare` deletes the private records after scoring.

Compare S+L with S and S+E+L with S+E. Keep the event alone if either pair
loses acceptances or correct first actions, adds rework, or fails to cut cost
at equal acceptance. Any private disclosure vetoes rollout. Here all arms
accept both jobs and L adds 12 units over S+E without saving a retry.
