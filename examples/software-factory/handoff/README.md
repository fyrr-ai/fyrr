# Send a finding to one assigned worker

A worker can keep a private note or ask a teammate to pick it up after a restart.
The sender gets a stable reference and can correct or withdraw the finding.
Both builds provide [worker commands](../../../docs/cli.md#fyrr-remember) in v0.3.0.

Put the full `fyrr` on PATH for the local deployment. Set `FYRR_READER_BIN` to
the reader-only executable to repeat the worker calls with that build too.

```sh
cd clients/python
uv run --locked pytest tests/test_factory_handoff.py
```

## How delivery works

fyrr stores the finding. Your trusted external runner or caller supplies notification
and deferred pickup. fyrr does not launch a worker or bundle an agent scheduler
integration. The example uses a callback that can recall immediately or save an
opaque reference for a later session.

## Connect the runner

Follow [task memory](../task_memory/README.md) to provision a closed namespace and
a shared SQLite job database in a runner-owned directory with mode `0700`. Keep the
database, lock file, source credentials and raw task operations outside worker
sandboxes. Only the runner accesses the writer. Reader MCP tools stay read-only.

With `examples/software-factory` on the Python path, start the callback in
the trusted runner. Supply an `authenticate(token)` function that looks up
the current `(job, actor)` or returns `None` for an unknown or revoked token.
In `authenticate`, compare tokens with `hmac.compare_digest` or look up a hash of the token.

```python
from handoff import Handoff, callback

runner = Handoff(memory, reviewer, passed, inbox)
with callback(runner, authenticate) as server:
    endpoint = f"http://127.0.0.1:{server.server_port}"
    # Give each worker this endpoint and its own token through the scheduler.
    server.serve_forever()
```

Set `FYRR_HANDOFF` to the endpoint and inject a separate random
`FYRR_HANDOFF_KEY` into each worker's environment. Keep the example on
loopback. For remote workers provide a trusted HTTPS endpoint. The CLI posts
`{"id":null,"argv":["remember"],"body":{...}}` with bearer authentication.
The callback generates a reference for a new finding with a null ID.
Commands without stdin use a null body. Only the runner supplies the job and
actor to `runner.run(job, actor, key, argv, stdin)`.

- Authenticate the actor and load the original job, its current allowed readers
  and maximum deadline from the scheduler. Use tenant-local identities and a fresh
  assignment ID on reassignment. Set `reviewer` to the current reviewer or `None`.
- Generate `key` with `uuid4().hex` once per new request and persist it before
  dispatch. Reuse it on retries. Resolve existing references under the original job.
- Supply a `TaskMemory` whose `current` checks the live assignment, branch and revision
  and whose `can_read` checks each source. List every dependency in the finding.
  On closure or expiry, inspect under the original job and run task memory cleanup.
- `inbox(actor)` selects a private callback. Its only argument is the opaque key.
  Return normally after pickup or durable acceptance for later pickup. Raise on
  failure. Coalesce duplicate wakeups by key and process each `(id, version)` once.
  Always recall for fresh text.
- `passed(job, actor)` must confirm a recorded independent pass for this assignment
  and revision. A named delivery stays with that worker across reviewer changes.
  A pass remains required if they were reviewing when addressed, even after
  the role ends. Current reviewers and recipients of flagged conclusions also
  need a pass. A role delivery requires the original reviewer to still hold the role.
  Retry recall after the pass. Never log stdin, callback exceptions or results.

## Worker requests

Generate a fresh `id` with `uuid4().hex` and persist it before a send that
may need retrying. Pipe one JSON object to the command. The CLI accepts up to
16 KiB. Task memory also limits the complete stored record to 16 KiB.

```sh
# Sender. Use fyrr remember without a recipient for a private note.
printf '%s\n' '{"text":"Čaj 📦","reason":"timeout","evidence_refs":["incident:7"]}' |
  fyrr send reviewer --conclusion --id "$id"
fyrr remember --id "$id" --inspect
printf '%s\n' '{"text":"Čaj 📦 arrived","reason":"retested"}' |
  fyrr remember --id "$id" --replace 1

# Reviewer, with its own token, after an independent pass.
fyrr recall "$id"

# Sender, to stop further pickup.
fyrr remember --id "$id" --withdraw 2
```

Use `fyrr send AGENT` to address one allowed worker by name. Add
`--conclusion` to require an independent pass even for a non-reviewer.

A private note is `saved`. A successful callback makes the finding `pending` until
pickup. A successful recipient recall records `received`, even if the callback
then fails. Withdrawal records `withdrawn`.

On `unavailable`, inspect again. If delivery is still unconfirmed, retry the same
send or replacement with the original reference, version and input. An exact
retry can deliver a correction that already landed without writing another
version. On `stale_edit`, inspect before editing the latest version. Unknown and
forbidden references both return `withheld`. Fix malformed input on `invalid_request`.
