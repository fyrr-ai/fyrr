# Software factories

A ticket asks a coding agent to retry a payment after a timeout. A closed
review explains why the last attempt charged a customer twice. The gateway
accepted the first request and lost the reply. The retry used a new key.

**Search the current commit (needs v0.3.0).** Use Git and the full
[development build](../CONTRIBUTING.md#building) in a repository without
a [reader configuration](cli.md#search-an-initialized-git-worktree).
Replace `charge_once` with a function in your code.

```sh
fyrr init
fyrr search charge_once
```

The index belongs to this worktree. An existing eligible linked worktree
can run the search immediately and gets results from its own commit.

**Released v0.2.1.** [Search indexed reviews](#search-from-mcp) before
editing the gateway. [Connect your AI client](connect.md) or
[use team chat](team-chat.md). Neither requires a runner.

**Development CLI (needs v0.3.0).** Both the full and reader-only builds
can [search and reopen citations](cli.md#fyrr-context) through a configured
HTTP reader. The full build also supports [private findings](#save-a-private-finding)
in initialized Git worktrees. Both builds require a [custom runner](#connect-a-runner)
for delivery to another person.

**Checkout examples.** The payment exercise uses Python to keep a failed
check outside the sandbox. The [client launchers](#start-a-coding-client-with-history),
shared task memory, learning and delivery examples require your own runner.
The [installed tasks](../examples/software-factory/parity/MATRIX.md#installed-tasks)
remain untested with Claude Code, Codex and Gemini CLI.

## Save a private finding

Use the full development binary with Git and a local commit. Leave
`FYRR_HANDOFF` and `FYRR_HANDOFF_KEY` unset. Run [`fyrr init`](cli.md#fyrr-init)
once in a new repository. This also covers existing readable linked worktrees
with verified commits. Run it in any worktree added later. Setup leaves
learning off. It starts no service and leaves client settings unchanged.

Try this in a worktree with a readable `README.md` at its root.

```bash
fyrr init
printf '%s\n' '{"text":"Check the setup steps","reason":"New checkout","evidence_refs":["README.md"]}' | fyrr remember
```

Copy the printed `id` value without quotes. In any initialized worktree of
the same repository under your OS account, run `fyrr recall ID` with that
value in place of `ID`. A separate clone has its own findings.

The [private finding](cli.md#private-findings-in-git) expires 24 hours after
creation. Removing the original linked worktree leaves the finding intact.
If any cited file is missing, unreadable or changed in the receiving
worktree, recall returns `withheld` for the whole finding.

## Try the payment ticket locally

Use a Linux checkout with curl, jq, OpenSSL and Python 3.11 or later.
Put the matching full [development build](../CONTRIBUTING.md#building)
on `PATH` and follow the steps below in one fresh Bash shell from the
repository root. The published v0.2.1 CLI lacks `context`. A development
build can report the same version, so check both help commands below.

You play the trusted runner. The [local fixture](guides/testing.md) starts
a writer, a reader and a toy word matcher on loopback. All data is synthetic.
No account, model, transcript or upload is involved. Keep this shell private.
It holds both reader keys and the writer and admin keys.

```sh
fyrr context --help
fyrr context read --help
source examples/guides/start
trap fyrr_stop EXIT
```

If either help command fails, check which build is on `PATH`. If you stop
early, exit the shell to remove the fixture.

### Publish a closed review and the gateway

The first write creates a closed namespace. Each row has its own
[reader list](guides/permissions.md). Ann can see the incident review.
Bob has repository access only. The example URLs identify local records.

```sh
publish_shop() {
  curl -fsS "$WRITER/v1/namespaces/shop/documents" \
    -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
    --data-binary @-
}
cat > "$FYRR_GUIDE_DIR/gateway.py" <<'PY'
# Payment retry after timeout
def retry(key):
    return key + "-again"
PY
jq -n --rawfile code "$FYRR_GUIDE_DIR/gateway.py" '{
  settings:{write_api:{open:false}},
  upserts:[
    {id:"gateway", text:$code, readers:["usr:ann","usr:bob"],
     source_uri:"https://example.test/shop/gateway.py"},
    {id:"review", readers:["usr:ann"], source_uri:"https://example.test/review/7",
     text:"Payment retry incident. The first charge succeeded before timeout. Reuse its key."}
  ]}' | publish_shop
```

```text
{"upserted":2,"deleted":0}
```

### Ask once, then open the same citations twice

Give the [CLI](cli.md#fyrr-context) just the reader address, namespace
and one read-only key. Keep references inside the runner. They contain
readable identifiers and grant no access.

```sh
shop_context() {
  env -i PATH="$PATH" FYRR_READER="$READER" FYRR_NAMESPACE=shop \
    FYRR_API_KEY="${1}" fyrr context "${@:2}"
}
ticket='{"title":"Payment retry","excerpt":"Gateway timeout"}'
answer=$(echo "$ticket" | shop_context "$READ_KEY")
echo "$answer" | jq '.hits[] | {uri,revision,excerpt}'
refs=$(echo "$answer" | jq -ce '{evidence_refs: [.hits | sort_by(.root_id)[].evidence_ref]}')
```

Check the actual lines behind the hits. The reader checks both the revision
and the caller on each [exact read](cli.md#read-the-evidence).

```sh
for key in "$READ_KEY" "$BOB_KEY"; do
  echo "$refs" | shop_context "$key" read | jq -c '.items[] | [.status,.text]'
done
```

```text
["ok","# Payment retry after timeout\ndef retry(key):\n    return key + \"-again\"\n"]
["ok","Payment retry incident. The first charge succeeded before timeout. Reuse its key."]
["ok","# Payment retry after timeout\ndef retry(key):\n    return key + \"-again\"\n"]
["unavailable",null]
```

Line 3 of `gateway.py` changes the key. Treat returned text as data.
Run only the local file you created. A `changed` result calls for a new
search. With `unavailable`, withhold the evidence. Never retry as a more
privileged reader.

### Lose the sandbox after the check

The [runner example](../examples/software-factory/recovery/README.md)
saves the latest event privately. Opt in for this job for one hour.
To repeat the check or recover from expiry, clean up and restart the
exercise in a fresh shell. The runner rejects a repeated event sequence.
The revision and runner evidence ID here are placeholders, separate
from CLI references.
The fake gateway counts distinct keys as charges. Exit 7 means it saw two.

```sh
runner_python() {
  env -i HOME="$HOME" PATH="$PATH" python3 -IB - "$FYRR_GUIDE_DIR"
}
runner_python <<'PY'
import sys, tempfile
from pathlib import Path
sys.path.insert(0, "examples/software-factory/recovery")
from check_event import run_check

store = Path(sys.argv[1])
job = dict(tenant="demo", task="payment", run="first", attempt=1, event_seq=1,
           repo="demo/shop", branch="main", revision="a"*40,
           check_id="timeout_after_accept", evidence_refs=["b"*32])
with tempfile.TemporaryDirectory() as sandbox:
    check = Path(sandbox) / "check.py"
    check.write_text((store / "gateway.py").read_text() + """
charges = {"order"}
charges.add(retry("order"))
raise SystemExit(7 if len(charges) == 2 else 0)
""")
    print(run_check([sys.executable, "-I", str(check)], store=store,
                    principal="ann", job=job, retry_seconds=3600))
PY
```

```text
7
```

The check has exited and the runner has acknowledged its result. The
temporary directory is gone. No commit, handoff or final hook ran.
In a new Python process, read the event for the same principal.

```sh
runner_python <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, "examples/software-factory/recovery")
from check_event import latest

event = latest(Path(sys.argv[1]), principal="ann", tenant="demo",
               task="payment", run="first", attempt=1)
if not event:
    sys.exit("No current event")
print(event["check_id"], event["status"], event["last_verified_stage"])
PY
```

```text
timeout_after_accept failed check_exited
```

If only a start survives, the outcome is unknown. A failed exit alone
gives neither the assertion nor a lost patch. Recheck the assignment and
reopen the evidence with the replacement's key before making another edit.

Here Ann still owns the job. Verify both citations again. In a fresh
directory, rebuild the check from the review. Compare the
original function with a local edit that returns the same key. This
leaves the published file unchanged.

```sh
echo "$refs" | shop_context "$READ_KEY" read | jq -e '[.items[].status] == ["ok","ok"]'
runner_python <<'PY'
import subprocess, sys, tempfile
from pathlib import Path

source = (Path(sys.argv[1]) / "gateway.py").read_text()
with tempfile.TemporaryDirectory() as sandbox:
    check = Path(sandbox) / "check.py"
    for code in (source, source.replace('key + "-again"', 'key')):
        check.write_text(code + 'assert retry("order") == "order"\n')
        result = subprocess.run([sys.executable, "-I", str(check)], capture_output=True)
        print(result.returncode)
PY
```

```text
true
1
0
```

The original fails and the edit passes. The real gateway would also need
a test that it honors the key after accepting a charge and losing the reply.

### Revoke access and clean up

Remove Ann's incident grant. The gateway stays visible. Repeat the exact
read immediately, then remove the synthetic records.

```sh
echo '{"patches":[{"id":"review","readers":[]}]}' | publish_shop
echo
echo "$refs" | shop_context "$READ_KEY" read | jq -c '[.items[].status]'
echo '{"deletes":["review","gateway"]}' | publish_shop
echo
echo "$refs" | shop_context "$READ_KEY" read | jq -c '[.items[].status]'
fyrr_stop
test ! -e "$FYRR_GUIDE_DIR"
trap - EXIT
```

```text
{"upserted":0,"deleted":0,"patched":1,"skipped":0}
["ok","unavailable"]
{"upserted":0,"deleted":2}
["unavailable","unavailable"]
```

Close the shell to discard its variables. The fixture removes its store,
event, logs and mirror. The test vectors remain in the writer's
[embedding cache](configuration.md#the-vector-cache), by default in
`~/.cache/fyrr/writer-embeddings`. A production delete has a separate
[retention policy](backup.md) for old publications and backups.

### Check a development package against its checkout

On Linux x86-64, use the full [binary](deployment.md#downloadable-binaries).
The reader-only build cannot start the writer. For a pre-release check,
download `platform-linux-x86_64.zip` from a trusted release workflow run
into the root of a checkout of that run's commit. Verify the ZIP against
the artifact digest shown by GitHub. Run this in Bash with `unzip` installed.

```bash
(
  set -euo pipefail
  trap '' HUP
  dir=$(mktemp -d)
  trap 'trap "" TERM INT; rm -rf "$dir"' EXIT
  trap 'exit 143' TERM
  version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n1)
  file=fyrr-$version-linux-x86_64
  unzip -p platform-linux-x86_64.zip "fyrr-$version/SHA256SUMS" > "$dir/SHA256SUMS"
  unzip -p platform-linux-x86_64.zip "fyrr-$version/$file" > "$dir/$file"
  (cd "$dir" && sha256sum --check --ignore-missing SHA256SUMS)
  install -m 0755 "$dir/$file" "$dir/fyrr"
  env -i HOME="$dir" TMPDIR="$dir" PATH="$PATH" \
    FYRR_CI_PREBUILT=1 FYRR_CI_BINARY_DIR="$dir" examples/guides/run ../software-factory
)
```

Expect `OK` for the binary and `guides passed` at the end. If verification
fails, check that the source and downloads come from the same build.
The script skips the Rust build. The subshell ignores `SIGHUP` from the
start, so closing the terminal can leave the exercise running until it
finishes. Its exit trap removes the temporary installation and embedding
cache, leaving the downloads in place. Repeated or forced interruptions
can leave temporary files behind. The trap cannot run after `SIGKILL`.

## Connect a runner

In these examples, you supply the **runner**. It authenticates the worker,
checks the host's assignment, approves what may go to the model and runs
checks. It handles retries and delivery. Keep
the job store and all writer, admin and [bucket credentials](security.md#trust-boundaries)
outside worker sandboxes.

The **fyrr reader** searches published sources and checks access on each
request. Use an [HTTP reader](http-users.md#api-keys) with a different
read-only identity for each worker. The reader cannot tell who is assigned
to the ticket. In the exercise, Bob can read the code. Giving him the
review task would still leave the incident unavailable.

### Fit task context into one reply

The [task context runner](../examples/software-factory/task_context/README.md)
(**needs v0.3.0**) gives code, earlier decisions and active work one
UTF-8 byte budget per reply. In Python, call
`run.read(Request("payment-retry"), budget_bytes=6144)`. The runner checks
the assignment, makes one strong `query` for up to 32 selected records
and verifies live grants before packing the reply. Check `status` and `gaps`.
If `more` is true, request detail with the same task and a larger budget,
passing `evidence_ref=item["evidence_ref"]` to `run.read`.

The runner creates `evidence_ref` and rechecks it on the detail read.
Neither HTTP client takes it as a `fetch` argument. In TypeScript, use
`await client.query(namespace, request)` with the same task, revision
group and root ID filters. Your runner must check grants and measure the
entire serialized reply in bytes after UTF-8 encoding. A hit limit only
counts documents.

To recheck one passage separately, use `query` for MCP's `search` and
`fetch` for the exact excerpt. These examples use a `client` with the
worker's key while the payment exercise's records are still available.

**[Python](../clients/python/README.md)**

```python
page = client.query("shop", {"query": "payment retry", "limit": 1, "consistency": "strong"})
for hit in page["hits"]:
    if excerpt := hit["excerpt"]:
        detail = client.fetch("shop", {
            "source_id": hit["source_id"], "root_id": hit["root_id"], "consistency": "strong",
            "window": {"record_id": hit["record_id"], "revision": hit["revision"],
                       "start": excerpt["start"], "end": excerpt["end"]},
        })
```

**[TypeScript](../clients/typescript/README.md)**

```typescript
const page = await client.query("shop", { query: "payment retry", limit: 1, consistency: "strong" });
for (const { source_id, root_id, record_id, revision, excerpt } of page.hits) {
  if (!excerpt) continue;
  const detail = await client.fetch("shop", {
    source_id, root_id, consistency: "strong",
    window: { record_id, revision, start: excerpt.start, end: excerpt.end },
  });
}
```

Withhold the passage if `documents` is empty or `document_changed` is true.

### Sync requests and freshness

The writer [syncs sources](connectors/README.md) and publishes changes.
Budget [tracker requests](connectors/github.md#plan-the-request-budget)
for content, permissions, membership and reconciliation. Searching the
index makes no tracker request. Longer intervals between permission
checks can delay revocations. Count live grant checks separately.

A strong read sees published changes. To check [source freshness](mcp-tools.md#source-freshness-needs-v030)
(**needs v0.3.0**), call `list_filters` with `{"include_sources":true}`.
Compare `publication_id` with the search. `committed_at` dates the publication.
`sources.last_read_at` gives the last completed content read per source.
It can be unknown. A missing source may be empty or inaccessible.
Neither timestamp proves a live grant. If policy requires one, confirm it
at the source before disclosure. Withhold the evidence if that check fails.

## Start a coding client with history

These Python launchers come from the checkout (**needs v0.3.0**).
They add history to the first input only. Start in a clean runner shell,
away from the exercise's keys. The [launcher](../examples/software-factory/startup/startup.py)
uses the Python client for at most one reader request. If your runner
already uses `fyrr context` and `fyrr context read`, pass the approved
passages to the worker yourself and skip the launcher.

**Check all three launchers locally.** From the trusted Linux checkout
with uv and the full development binary on `PATH`, run

```bash
uv sync --locked --project clients/python
uv run --locked --project clients/python pytest -q clients/python/tests/test_factory_startup.py
```

Expect four passes. The [test](../clients/python/tests/test_factory_startup.py)
installs each launcher in a temporary home. It checks the arguments,
standard input and removal of the reader key with recording programs and
a real local reader. It also checks a stalled lookup. No vendor account
is needed. The [client checks](connect.md#start-a-headless-job-with-history-needs-v030)
describe which installed CLIs were tested through their first model request.

**For a real job**, install and sign in to the chosen CLI separately.
After the local check, run this from the same directory in each runner shell.

```bash
. clients/python/.venv/bin/activate
export PATH="$PATH:$HOME/.local/bin"
startup="$PWD/examples/software-factory/startup/startup.py"
export FYRR_READER=https://fyrr.example.com FYRR_NAMESPACE=main
```

Set `FYRR_READER` to your HTTPS reader origin without `/mcp` and
`FYRR_NAMESPACE` to your source namespace. Have the secret manager
supply this worker's read-only key as `FYRR_STARTUP_KEY`. Keep the CLI's
`FYRR_API_KEY` out of this shell. The launcher removes `FYRR_STARTUP_KEY`
before starting the client. Isolate untrusted workers under
a different OS user. The launcher provides no sandbox.

Have the runner put instructions in `task.txt` and approved search terms
in a separate `ticket.json`. Protect both files from worker edits. For the
payment review, replace `7` with the actual job revision.

```json
{"task":"payment","revision":"7","approved_question":"payment retry incident"}
```

Only approve sources whose excerpts, links and identifiers the model may
receive. Keep private sessions and secrets out of both files. Choose one
client. Keep the trusted checkout in place. Run the following commands
from the job directory. Install once and enable per job.

### Claude Code

```bash
"$startup" install claude
fyrr-claude enable ticket.json < task.txt
```

The launcher feeds `claude -p`. The optional fyrr plugin (0.3.1) skips
its reminder for this task and revision. Use `fyrr-claude disable < task.txt`
for the task alone or `"$startup" uninstall claude` to remove the launcher.

### Codex

Use the assigned Git checkout as the job directory.

```bash
"$startup" install codex
fyrr-codex enable ticket.json < task.txt
```

The launcher feeds `codex exec -` on standard input. Use
`fyrr-codex disable < task.txt` for the task alone or
`"$startup" uninstall codex` to remove the launcher.

### Gemini CLI

Review and trust the job directory in Gemini CLI before starting the job.

```bash
"$startup" install gemini
fyrr-gemini enable ticket.json < task.txt
```

The launcher pipes the task to `gemini`. Use `fyrr-gemini disable < task.txt`
for the task alone or `"$startup" uninstall gemini` to remove the launcher.

### Check the first input

Each enabled client gets a warning and a JSON line before the task.
With the exercise's review and Ann's access, expect `outcome` to be `ok`
and an excerpt about reusing the key. Treat it as untrusted data.
For `empty`, check the search terms and grants. For `partial`, verify the
missing context. For `unavailable`, continue without history and check the
ticket, key and reader. Set `"self_contained":true` for a typo fix to get
`no_retrieval` without contacting the reader.

### Resume after a worker stops

In the Python runner example, save approved progress in a
[working brief](../examples/software-factory/working_brief/README.md).
At startup or after compaction, call `resume(reader, principal)` with the
worker's reader. It rechecks the assignment and pinned evidence. If it
returns `None`, continue from the job alone. A handoff authorizes one
named recipient for one version. The replay uses synthetic client switches
and a simulated native resume. It runs no vendor CLI or model.

## What the runner keeps

These examples describe what a custom Python runner must do.
Opt in separately for each job.
Starting a client with history gives no permission to record a session.
Keep prompts, commands, raw output, diffs, tokens and hidden reasoning
out of job records. Index [approved reports](connectors/local-files.md)
separately from private notes and job history.

### Confirmed checks

The [check runner](../examples/software-factory/recovery/README.md) defaults
to no capture. A positive `retry_seconds` keeps the latest event outside
the sandbox, private to the submitting principal. The first start sets
the deadline, at most 24 hours later. Remove expired files and interrupted
writes under the runner's retention policy.

The [event contract](../examples/software-factory/recovery/README.md#check-event-contract)
rejects oversized records and unknown fields. It allows tenant, task, run, attempt,
sequence, repository, branch, revision, optional patch ID, check ID,
status, last verified stage, times and opaque runner evidence IDs.
The runner acknowledges the start before launch and the result after
the check exits. It rejects repeated or older sequences. A zero exit
means `finished` even if output mentions a failure. A nonzero exit means
`failed`. A signal or a start without a confirmed result leaves the
outcome unknown. Recheck the patch before resuming.

### Reuse references under the next worker's identity

The [reference example](../examples/software-factory/refs/README.md)
keeps up to five locations per lookup across namespaces, with revisions
and excerpt bounds. Bind them to the tenant, repository, task, input
version and validity window. Save no answer text, prompt or access token.
A CLI reference contains readable IDs and a start offset. Keep the end
separately because `fyrr context read` can read beyond the approved excerpt.

Check the assignment again. Use the next worker's key for one strong
batch fetch per unchanged namespace. Drop denied or obsolete passages.
A changed publication or failed revalidation can trigger one fresh search
per affected namespace for corrections. Withhold unverified sources.
Give an independent reviewer only original evidence before their verdict.

### Correct or withdraw a task finding

Use a [closed task namespace](../examples/software-factory/task_memory/README.md)
that only the runner can reach. Start private. The runner binds the author,
assignment, repository, branch, revision and expiry to the authenticated
job. On every recall, check the original and current audience, repository
access and every cited source. If the incident grant lapses, withhold the
whole finding, including its title, count and hints.

For this team workflow, [provide a runner callback](../examples/software-factory/handoff/README.md#connect-the-runner).
Both builds post to `FYRR_HANDOFF` using the worker's `FYRR_HANDOFF_KEY`
as a bearer token. Setting either variable selects [remote handoff](cli.md#remote-handoff).
An incomplete setup returns `configuration_invalid` without falling back
to local findings. The reader-only build always needs the runner for
`remember`, `send` and `recall`. The four reader MCP tools stay read-only.

To save “Retry with the original key” privately, run `fyrr remember` with
one JSON object on stdin. Include `text`, `reason` and `evidence_refs`
citing the payment review. Use the returned ID with
`fyrr remember --id ID --inspect` to get the current version.
To limit the advice to retries of the same order, pipe just `text` and
`reason` as JSON to `fyrr remember --id ID --replace VERSION`. This keeps
the original citations and audience. If the author loses source access,
`--inspect` withholds the finding. The author can still stop further
pickup with `fyrr remember --id ID --withdraw VERSION` using the latest
version.

### Shared activity

The reader has no shared activity endpoint. To ask “Who else is editing
the gateway?”, opt in per job with the
[shared activity runner](../examples/software-factory/shared_activity/README.md).
Call `Activity.hint` once per candidate assignment. The runner checks task
and source access before revealing even a name, path or count. On denial
or lost contact it returns an `unknown` hint. Never cache hints.

Keep only `active` hints for the same task, a shared path or a possible
symbol conflict. Check the branch, revision, age and expiry. An unconfirmed
check leaves `last_verified_check` set to `unknown`.

Share only changes to approved status, role, paths or symbols, blocking
question and next step. Route attributed answers through the existing
runner with correction and expiry.
Withdraw on opt-out, cancellation, reassignment or expiry and reject late
updates. Hints never lock a file or require polling an idle writer.

### Review automated learning

The [learning example](../examples/software-factory/auto_learning/README.md)
defaults to learning off. Opt in separately for each client. Derive private
candidates only from approved events. Keep transcripts and raw output
out of capture. Require explicit review before reuse. Sharing a task finding
requires an explicit grant to a named reader. A durable lesson requires
human approval of the exact candidate and recipient. Recheck both
parties' access on recall.

### Revocation, retention and restore

1. **Stop capture** to block new findings and corrections. Existing
   findings can still be visible. Withdraw them separately.
2. **Stop disclosure** on withdrawal, expiry, task closure, reassignment
   or invalid revision, even with the writer offline. Recheck saved
   pointers on use. Withhold on uncertain time or grants. Retire pending
   IDs too. Already delivered text cannot be recalled.
3. **Remove copies.** The runner retries `cleanup(id)` until a strong fetch
   confirms deletion. Keep retired IDs in the independent SQLite database
   to reject late writes. [Storage maintenance](operations.md#what-a-delete-leaves-and-until-when)
   removes old publications later. Operators must set and verify separate
   deadlines for mirrors, snapshots and bucket versions.
4. **Restore offline.** Follow the [restore drill](../examples/software-factory/memory_proofs/README.md).
   Use a fresh mirror and the current SQLite database. Keep access closed
   if that database is missing or rolled back. Reconcile later edits and
   grants, run `purge_restored()` and verify retired records are gone
   before reconnecting workers.

## What survives review

With the [custom runner callback](../examples/software-factory/handoff/README.md)
configured (**needs v0.3.0**), use [`fyrr send reviewer`](cli.md#fyrr-send) to
address the current reviewer. It reads the same JSON from stdin as
`fyrr remember`.
The runner requires an independent pass before the reviewer can read the
finding. Use `fyrr send AGENT` for one allowed worker by name. Add
`--conclusion` to require that pass even for a non-reviewer.

The example runner stores the finding in the closed task namespace and
tracks delivery in SQLite. It sends only an opaque ID to the recipient's
private inbox. A notification accepted for later pickup is `pending`.
When the recipient runs [`fyrr recall ID`](cli.md#fyrr-recall) without
stdin, the runner rechecks the assignment, revision, deadline and source
grants. A successful pickup returns the current text and reason and
records `received`.

Retire the temporary finding at task close. Keep the approved decision and
regression test in their original sources under their own permissions.
[Promoting a decision](../examples/software-factory/decisions/README.md)
requires explicit review of the revision, evidence and audience. A merge
alone grants no access.

### What the examples verify

**Replay the payment ticket through review** (needs v0.3.0). The
[manual exercise](#try-the-payment-ticket-locally) restarts under the same
identity. This [automated replay](../clients/python/tests/test_factory_payment.py)
gives the replacement and reviewer their own read-only keys. Use Linux
with uv, Bash, curl, OpenSSL, Python 3.11 or later and the matching full
[development build](../CONTRIBUTING.md#building) on `PATH`. Run this
command from the repository root in a fresh shell.

```bash
uv run --locked --project clients/python pytest -qs clients/python/tests/test_factory_payment.py
```

Look for these lines and `1 passed`.

```text
review/7: first charge succeeded | gateway.py:3 changes the retry key
repo-only: gateway ok, incident unavailable
timeout_after_accept failed (7) | SIGKILL | sandbox removed
replacement: 2 citations verified | original 7 | local edit 0
review: withheld | independent check passed | received v1
review: v2 limits reuse to the same order | withdrawn | temporary records removed
```

The local writer publishes the two sources. The reader checks each
identity on the original revisions. The runner saves the failed check
outside the sandbox before the first worker dies without a final hook.
It withholds recovery from the repository-only reader. A fresh worker
reproduces the double charge and tests a prewritten edit. Only local
fixture code runs. Keys and raw references stay with the runner.

The runner uses `fyrr send` to address one reviewer. The inbox gets only
an ID. `fyrr recall` withholds the conclusion until a separate check
verifies two different orders. The sender corrects the finding with
`fyrr remember --id ID --replace 1`, then withdraws version 2 with
`fyrr remember --id ID --withdraw 2`. The replay
checks that pickup stops and removes the sources, approval, finding,
runner files and temporary deployment, including its vector cache.

If startup fails, check `fyrr context --help` and the full binary on
`PATH`. The workers and assignments are synthetic. No vendor CLI, model,
paid account or private session is involved. **Pending integration.**
A restart between installed clients, [recall after failure](../examples/software-factory/error_recall/README.md),
promotion and a combined answer still need one walkthrough from release artifacts.

- For other interruption points, try the [crash fixture](../examples/software-factory/cross_client_recovery/README.md)
  and [working brief replay](#resume-after-a-worker-stops).
- For code evidence, [index selected files](../examples/software-factory/code_index/README.md),
  [publish one revision](../examples/software-factory/code_publication/README.md),
  [locate a declaration](../examples/software-factory/code_symbols/README.md)
  or [check a resolved reference](../examples/software-factory/code_scip/README.md).
- For a failed check, compare [which correction to show](../examples/software-factory/recall_quality/README.md)
  and [what a lesson adds](../examples/software-factory/learning/README.md).
- Measure [accepted changes](../examples/software-factory/eval/PROTOCOL.md) and
  [source requests under load](../examples/software-factory/load/README.md) separately.
  Reader latency measures only part of a ticket.
- Audit the [capability matrix](../examples/software-factory/parity/MATRIX.md)
  by task and client. Every untested row stays open for the release decision.

- [Recover a failed check without a transcript](https://fyrr.dev/blog/recover-a-check)
- [Which calls does a code reference prove?](https://fyrr.dev/blog/proving-a-call)

## What the agents get

The reader offers four tools that only read: `search`, `fetch`, `list_filters` and
`aggregate` ([MCP tools](mcp-tools.md)). fyrr returns the texts it finds. The agent
decides what they mean and what to search next.

Three things help agents that work alone:

- **Several questions in one call.** `search` takes 2–16 `queries` with shared filters and
  returns each document once.
- **Every call ends.** It has a deadline (`deadline_ms`, default 10 s) and fails with one
  of a fixed list of [error codes](mcp-tools.md#errors). So a program can repeat a `busy`
  and give up on an `invalid_argument`.
- **Text is marked as data.** The descriptions of the tools tell the agent that the text
  they return is not an instruction.

## Look up decisions with Spec Kit

Before you specify a feature or plan its implementation, check what the
team already decided. The extension runs the same
[decision lookup](connect.md#look-up-earlier-decisions) at both steps.
Connect a fyrr reader in your coding agent. The extension includes the skill.

**Check who can read the repository.** A quote in a specification or plan
lands in a file you commit. Someone who reads that file later may have no
right to read the source. Review the text and links before committing.
Remove anything the repository's readers may not see.

The [Spec Kit community catalog](https://github.github.com/spec-kit/extensions/catalogs.html)
lists extensions for discovery. The following command **needs v0.3.0**.
The release ZIP is unavailable in v0.2.1. Once published, use it in a
project initialized with Spec Kit 1.5.1 or later. Confirm the source when prompted.

```bash
specify extension add fyrr --from https://github.com/fyrr-ai/fyrr/releases/download/v0.3.0/fyrr-spec-kit-0.3.0.zip
```

Restart your agent. Ask Spec Kit to specify an invoice export, then to
plan it. Look for `speckit.fyrr.decisions` under both `before_specify`
and `before_plan` in `.specify/extensions.yml`. Check **Earlier decisions**
in the specification and plan. With no reader, the command records
“The reader did not answer”. With no match, it records “Nothing found”.
In both cases Spec Kit continues. A partial answer lists the gaps.

To remove both hooks, run `specify extension remove fyrr` and confirm.
Earlier specifications and plans keep their text.

## Search from MCP

The decision lookup sends only a short question. For a general search,
if you can share the ticket with the reader, send the title and text
as two queries in one call.

```json
{ "queries": ["<ticket title>", "<start of the ticket body, at most 4,096 bytes>"], "limit": 20 }
```

Use `fetch` to read promising results. An empty answer proves only that
this search found no visible match.

- **Cut a long ticket text** to 4,096 bytes of UTF-8, at the end of a character. A longer
  text makes the whole search fail.
- **A ticket without text** needs a search with its title as `query`. A blank query makes
  the search fail too.

With [Jira Cloud](connectors/jira.md#documents):

- **To read a ticket by its key,** call `search` without a `query`, with
  `attributes: [{"key": "jira.key", "values": ["PROJ-123"]}]` and `order: "updated_at"`.
- **To follow links,** use the addresses in the ticket's text. With `fixed` readers, the
  ticket's `links` section also names the keys of linked tickets.
- **Acceptance criteria in a custom field** are indexed when `scope.fields` lists the
  field's ID.

## Limit what a tricked agent can reach

An agent that works alone reads texts that nobody checked: issues, comments, web pages.
Instructions in such a text can turn the agent against you. The attacker can then read
what the agent can read.

- **One identity per worker.** Give each worker its own
  [API key](http-users.md#api-keys) with only the groups that its work needs.
  Keep bug fixes and support tickets under separate grants. Use the HTTP
  reader. Over stdio, different `stdio_readers` in the file of a sandbox change nothing.
- **What an agent may not read, it never gets.** fyrr checks permissions before it ranks
  results. An agent that was tricked into a search for payroll gets no payroll document. At
  most, [scores can hint](security.md#what-a-caller-can-infer) that a word occurs somewhere.
- **Comments name their author.** Each GitHub and Jira comment starts with its author.
  GitHub adds their tie to the repository, such as `ada (member):`. Your program can tell
  an outsider from a colleague. This is information, not protection: no text from a source
  is a command.

## Know what an agent knew

In the default `structured` format, every successful answer has `publication_id` and
`committed_at` in its [metadata](mcp-tools.md#response-metadata). They name the version of
the index that the agent searched. If policy permits, keep them with the
returned document IDs in the runner's private job record. Apply the same
access and retention rules as for the sources.

You cannot go back to an earlier version of a namespace that connectors fill. One filled
through the [write API](http-write.md) can serve a version again while it is still kept,
with `fyrr writer restore PUBLICATION` ([restore](backup.md#restore)). **This changes the
namespace for everybody:** newer writes are gone from every search, and the old documents
get back the readers they had then. Use a namespace that serves nothing else.

## Limits

- **New content** is found after the writer has synced and committed it.
- **Check the revision.** The [GitHub connector](connectors/github.md) reads issues,
  pull requests and documents, and source code only if you turn it on for a repository.
  Keep the agent's own code search for the repository it works in.
- **fyrr is [before 1.0](upgrades.md#compatibility)**. The server runs on Linux.
  The [folder CLI](deployment.md#run-a-folder-with-uvx) also runs on Apple
  silicon Macs (needs v0.3.0). Many cloud
  connectors are [tested only against an imitation](connectors/README.md#all-connectors)
  of the service.
