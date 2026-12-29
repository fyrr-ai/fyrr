# Trace or remove a task finding

Use one serial, trusted Python runner per project. This example needs v0.3.0.
With `fyrr` on PATH, run the restore drill from the repository root.

```sh
cd clients/python
uv run --locked pytest tests/test_factory_memory_admin.py
```

Follow [task memory](../task_memory) for the closed namespace, runner keys,
source checks and Job. Keep personal notes separate. Import `Admin` and
`Store` from `memory_admin` with `examples/software-factory` on the Python path.

- Construct `Admin(memory, (tenant, repo), authenticate, approved, stores)`.
  Use a fresh TaskMemory and call `setup()` once. Keep its private SQLite
  database current across restarts and restores. Block service if it is lost.
  Route all operations through this runner, including derivative delivery.
- `authenticate(token)` returns a current project identity or None. Reserve
  `operator` for the project removal and audit grant. To read content even
  this identity needs the original and current audience and every live grant.
- `run(token, job, request)` accepts task memory requests. Use
  `{"op":"inspect","id":"f1"}` or `export` to see the authorized revision
  history, sources, audience, reasons and effective deadline. Task findings
  are unreviewed. Only the author can correct or withdraw a version.
- `control(token, "delete", "record", "f1")` confirms durable denial.
  Use `"subject", author` with runner approval via `approved(author)`, or
  `"project"` for all findings. On source deletion pass `"source", ref` to
  retire every dependent finding and block new uses. For a project or
  subject, `pause` blocks use until `resume`. `opt_out` persists across resume.
  Neither promises erasure. Still run the author's closing `inspect` on
  expiry or job closure so blocked findings retire too.

Register each name in `STORES` with `Store(check, deadline, external)`.
Index every derivative by all contributing IDs. Before reuse, recall each
finding and match its version. `check(id, purge)` removes all revisions when
asked, then counts remaining copies or returns None on uncertainty. Use Unix
deadlines or None. Publications and backups are checked read-only.

Run `audit(token, retry=True)` after withdrawal, deletion and **before serving
a restore**. Each ID lists the confirmed request, stores and outstanding work.
Only a verified zero means `purged`. The active store needs a confirmed
writer delete and an empty read. An empty filtered read alone, even after
a skipped delete, leaves it `unknown`.
A timeout or missing adapter stays `unknown`, other errors stay `failed`.
Retry both. A backup can remain `retained` after active purge and even past
its deadline. Keep tombstones and verify expiry with the retention owner.
The drill uses local adapters for derivative and retention evidence and
copies a real fyrr backup back to fresh storage.
