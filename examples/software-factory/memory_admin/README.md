# Trace or remove a task finding

Use one serial, trusted Python runner per project. This example needs v0.3.0.
With the full `fyrr` on PATH, run the restore drill from the repository root.
To run the review restore with both readers, set `FYRR_READER_BIN` to the
reader-only binary or use sibling builds at `full/fyrr` and `reader/fyrr`.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_memory_admin.py
```

Follow [task memory](../task_memory) for the closed namespace, runner keys,
source checks and Job. Keep [personal notes](../../../docs/security.md#private-notes)
outside the project namespace, key scope and removal inventory. Import `Admin` and
`Store` from `memory_admin` with `examples/software-factory` on the Python path.

- Wrap a fresh TaskMemory in [`memory_proofs.Runner(memory, capture, confirm)`](../memory_proofs/README.md).
  Construct `Admin(runner, (tenant, repo), authenticate, approved, stores)`
  and call `admin.setup()` once. Keep its private SQLite
  database current across restarts and restores. Block service if it is lost.
  Passing `TaskMemory` directly enables capture and rechecks `current` and
  `can_read` before disclosing a finding. Use that form only when those
  callbacks share a consistent authority snapshot for the whole request.
- Route **every task request and derivative delivery through `Admin.run`**.
  Before delivery, recall each contributing finding and match its version.
  Never use `admin.runner.run`, `save_page` or `brief` directly. They bypass
  project controls such as `pause` and `opt_out` and the admin removal index.
  Use `admin.runner` only for the offline restore calls `begin_restore`,
  `correct_restore` and `purge_restored`.
- `authenticate(token)` returns a current project identity or None. Reserve
  `operator` for the project removal and audit grant. To read content even
  this identity needs the original and current audience and every live grant.
- `run(token, job, request)` accepts task memory requests. Use
  `{"op":"inspect","id":"f1"}` or `export` to see the authorized revision
  history, sources, audience, reasons and effective deadline. Task findings
  are unreviewed. Only the author can correct or withdraw a version.
  On `stale_edit`, inspect the live finding again before choosing a version.
- `control(token, "delete", "record", "f1")` confirms durable denial.
  Use `"subject", author` with runner approval via `approved(author)`, or
  `"project"` for all findings. On source deletion pass `"source", ref` to
  retire every dependent finding and block new uses. For a project or
  subject, `pause` blocks use until `resume`. `opt_out` persists across resume.
  Neither promises erasure. Still run the author's closing `inspect` on
  expiry or job closure so blocked findings retire too.

## Check every copy

Register each name in `STORES` with `Store(check, deadline, external)`.
Index every derivative by all contributing IDs. `check(id, purge)` removes all
revisions when asked, then counts remaining copies or returns None on uncertainty. Use Unix
deadlines or None. Publications, backups and review history are read-only
during an audit.

For [reviewed findings](../memory_review/README.md), keep a private inventory
outside the backup. For each task ID, record every `(topic, finding_id, version)`
from the review owner, updating the version after each action. Include both
sides of a replacement and every contributing task of a merged finding.

- Register `memory_admin.review_history(journal, chains)` as `review_history`.
  Map each task ID to its list of receipts in `chains`. Use an empty list only
  for a verified absence. A missing list or version mismatch stays `unknown`.
  The adapter sums the revisions reported by owner inspection. Superseding
  or withdrawing a finding leaves those revisions in the journal.
- Have the owner withdraw affected live findings, including pinned ones.
  Record every private approval ID before publication, including amendments.
  Supply a `review_promotions` adapter to remove and check those documents.
  An empty worker view cannot verify deletion. Check caches and other
  derivatives separately.

Run `audit(token, retry=True)` after withdrawal, deletion and **before serving
a restore**. Each ID lists the confirmed request, stores and outstanding work.
Only a verified zero means `purged`. The active store needs a confirmed
writer delete and an empty read. An empty filtered read alone, even after
a skipped delete, leaves it `unknown`.
A timeout or missing adapter stays `unknown`, other errors stay `failed`.
Retry both. A backup can remain `retained` after active purge and even past
its deadline. Keep tombstones and verify expiry with the retention owner.

## Restore offline

Follow the [runner restore steps](../memory_proofs/README.md#restore-while-workers-are-disconnected)
with the current admin ledger, review journal and inventory. Keep workers
disconnected. Call `admin.runner.begin_restore(active)` before switching
storage. Replay missing writes through the private `TaskMemory`. Retry each
unconfirmed withdrawal through `admin.run` with the original author, job,
ID and version. An exact retry can recover a recorded acknowledgement.
A crash between retirement and recording the reply can leave it unconfirmed.
Never substitute the backup's version. Stop if any reply remains unconfirmed.

Repeat the audit on restored copies and call `admin.runner.purge_restored()`.
Reconcile any stale active finding against the latest confirmed correction.
Before reconnecting, check current grants and each audience's review view.
Track outstanding retention separately. The drill copies real namespaces
to fresh storage and uses local inventories for cache and retention evidence.
