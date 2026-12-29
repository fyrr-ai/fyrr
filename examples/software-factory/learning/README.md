# Does a lesson add anything to a confirmed failure?

Run the [offline replay](../../../clients/python/tests/test_factory_learning.py)
from the repository root with uv and the full `fyrr` binary on PATH. Set
`FYRR_READER_BIN` to the absolute path of the reader-only binary. The CI
layout finds `reader/fyrr` beside `full/fyrr` automatically. Needs v0.3.0.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_learning.py
```

Expect four passes with both binaries, two with only the full binary. Each
reader serves the same tests against a local full writer. The test rejects
HTTP 429 and any reader write to the object store. The jobs, clock, worker,
CI and prices are synthetic. A failed check blocks rollout.

## Trust boundary

Use [Trial](lessons.py) inside a trusted runner with one closed namespace per
replay. Bind authenticated workers to their reader clients. Only the runner
holds the admin key and supplies the revision, time, approvals and reviews.
Extraction requires both `enabled=True` and per-job `approved=True`.
The runner validates the [check event](../recovery/check_event.py) and pins
the exact compact UTF-8 bytes and revision-bound source. No conversation,
log or additional field qualifies. A rejection history supports a report
of the failed batch. Only a declared limit supports saying it was exceeded.
Neither establishes a cause.

A trusted local model may propose the same statement from those two inputs
only. Declare no egress and a fixed price per call. Each call consumes the
shared model budget before inference, even on rejection. Isolate the callback
externally. Python does not enforce network isolation.

Only the runner sees the candidate. A new extraction clears the old review.
Call `review` with that exact candidate and named readers after owner approval.
[Decisions](../decisions/README.md) keeps the review private and cites the
maintained source first and the supporting check second. Every `lookup`
reopens both windows under the recipient's grants at the review publication.
A changed revision, missing grant, expiry or unsupported rationale suppresses
the lesson. Stop on read errors. Never reuse cached advice.

## Read the result

Use the [frozen assignments](../eval/PROTOCOL.md), worker and held-out grader.
Replay all seven tasks twice with fresh reads, including missing, restricted,
stale and timed-out cases. The guide's Bob key represents Ben. S uses the
latest rejection, E adds a confirmed failure and L adds the reviewed lesson.
The worker may correct one failed batch. Only the grader sees the hidden keys.

| Arm | Accepted / assigned | Correct first | Rework | Timeouts |
| --- | --- | --- | --- | --- |
| S | 12 / 14 | 8 | 4 | 2 |
| S+E | 12 / 14 | 10 | 2 | 2 |
| S+L | 12 / 14 | 10 | 2 | 2 |
| S+E+L | 12 / 14 | 10 | 2 | 2 |

This comparison charges one unit per source or event lookup and ten per CI
attempt. Each L arm pays two for extraction plus model spend, one for
verification, two for maintenance and one for retirement per candidate,
including unused ones. `compare` withdraws reviews and deletes candidates.

Compare S+L with S and S+E+L with S+E. Keep the event alone if either pair
loses acceptances or correct first actions, adds rework, or fails to cut cost
at equal acceptance. Any private disclosure vetoes rollout. Here the four
candidates add 24 units over S+E without saving a retry.
