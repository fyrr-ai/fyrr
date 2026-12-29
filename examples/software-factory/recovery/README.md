# Recover the last check after a worker stops

A trusted Python 3.11+ runner can keep one private `check_event` per job
attempt on a local Linux filesystem. No session hook or commit is needed.
Recovery is off by default. Give only an approved job a positive
`retry_seconds` value. The first start sets the deadline, at most 24 hours
later. A later check can shorten it. Reads at or after expiry return
`None`. The runner's retention policy removes expired files and any
interrupted temporary writes. There is no background writer.

## Runner boundary

Use an existing runner-owned directory (mode `0700`) outside the sandbox.
Keep it inaccessible to workers. The scheduler authenticates the submitting
principal and supplies the approved job, window and command separately.
Use a trusted launcher that isolates worker code and reports the check's
actual exit status. This module does not create a sandbox. Never accept
these arguments from a worker, model, transcript or log.

From this directory, run this synthetic check in Python.

```python
import sys
import tempfile
from pathlib import Path
from check_event import Job, latest, run_check

job: Job = {
    "tenant": "demo",
    "task": "task-7",
    "run": "run-3",
    "attempt": 1,
    "event_seq": 1,
    "repo": "demo/shop",
    "branch": "fix/košík",
    "revision": "a" * 40,
    "check_id": "cart",
    "evidence_refs": ["b" * 32],
}
with tempfile.TemporaryDirectory() as directory:
    store = Path(directory)
    run_check(
        [sys.executable, "-c", "assert 2 + 2 == 5"],
        store=store,
        principal="owner",
        job=job,
        retry_seconds=3600,
    )
    print(latest(store, principal="owner", tenant="demo", task="task-7", run="run-3", attempt=1))
```

The example prints a `failed` event at sequence 2. In production keep the
directory across restarts. Look up results only for the authenticated
principal. Check current assignment and source permissions before using
any evidence. A valid event alone grants no access.

## Check event contract

- [Job and CheckEvent](check_event.py) define the exact fields. Use approved
  identifiers only. The runner rejects unknown fields, common secret markers
  and records over 4,096 compact UTF-8 JSON bytes. Never put sensitive text
  in identifiers. Commands, streams, prompts, diffs and identity credentials
  stay out of the event. The principal scopes the storage key.
- Use positive integers for `attempt` and `event_seq`. Reserve two successive
  numbers per check within a principal, tenant, task, run and attempt.
  A stale or repeated sequence raises `ValueError`. Give independent
  concurrent branches separate attempts.
- Use full lowercase Git hashes (40 or 64 hex digits) for `revision` and
  optional `patch_id`. Omit an unavailable patch ID. An ID cannot restore
  unsaved changes. Supply one or more opaque 32-digit lowercase hex
  `evidence_refs` issued by the runner for the source job or test.
- `recorded_at` and `expires_at` are Unix seconds. Each acknowledgement
  follows file sync, atomic replacement and directory sync. A restart
  reads only the latest record. If recording fails, re-read it before
  retrying. Do not infer a result from an exception or partial output.

| Last observation | status | last_verified_stage |
| --- | --- | --- |
| Start acknowledged before launch, no result yet | started | check_started |
| Check killed by a signal | unknown | check_started |
| Check exited nonzero | failed | check_exited |
| Check exited zero | finished | check_exited |
