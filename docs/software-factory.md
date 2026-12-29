# Software factories

A ticket asks a coding agent to retry a payment after a timeout. A closed
review explains why the last attempt charged a customer twice. The gateway
accepted the first request and lost the reply. The retry used a new key.

Use fyrr to find the review before editing the gateway. Then run the check,
discard the working directory and see what a replacement can verify.
For your own searches, [connect your AI client](connect.md) or
[use team chat](team-chat.md).

## Try the payment ticket locally

This exercise **needs v0.3.0**. Use a Linux checkout and the matching full
[development build](../CONTRIBUTING.md#building) on `PATH`. The 0.2 CLI
lacks `context`. Run the exercise through cleanup from the repository root in one
fresh Bash shell with curl, jq, OpenSSL and Python 3.11 or later.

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

## Connect a runner

- **Writer.** [Sync the sources](connectors/README.md) and publish. Sync
  spends tracker requests. Searching the index spends none. A strong read
  sees published changes. Check [source freshness](mcp-tools.md#source-freshness-needs-v030)
  (needs v0.3.0) and budget for live permission checks when the source
  can change before sync. Reader latency measures only part of a ticket.
- **Reader.** Share an [HTTP reader](http-users.md#api-keys) with a separate
  identity per worker. Give workers no writer, admin or bucket credentials.
  [Bucket access](security.md#trust-boundaries) exposes the whole index.
- **Runner.** Own assignments, checks, delivery, acknowledgements and retries.
  The [startup example](connect.md#start-a-headless-job-with-history-needs-v030)
  (needs v0.3.0) can pass approved evidence to Claude Code, Codex or Gemini CLI.
  Use `self_contained` to skip retrieval for an ordinary task such as fixing
  a typo. If the reader is down, continue without history.

## What survives review

Keep check capture off unless a project opts in. Let the runner remove
expired files. For an assigned reviewer, send a temporary warning to check
key reuse only while the assignment, revision and incident access still
hold. Publishing a document does not deliver it. Withhold even the hint
if a grant is uncertain. A copy has its own permissions.

The [task finding example](../examples/software-factory/task_memory/README.md)
(needs v0.3.0) shows how the author can inspect, correct and withdraw a
finding. Retire it when the task closes. Keep only the approved decision
and regression test in their original sources under their own permissions.
Index [approved reports](connectors/local-files.md) separately from private
job history. Never ingest sessions by default.

**Pending integration.** This exercise restarts a Python process under
the same identity. The separate [crash fixture](../examples/software-factory/cross_client_recovery/README.md)
uses synthetic client labels. Recovery across installed clients, addressed
delivery, recall on failure, promotion after review and one combined answer
still need an end-to-end walkthrough.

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
lists extensions for discovery. To install from the release ZIP
(**needs v0.3.0**), run this command in a project initialized with Spec Kit
1.5.1 or later. Confirm the source when prompted.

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

- **One identity for each kind of agent.** Give the agents that fix bugs one
  [API key](http-users.md#api-keys) and those that answer support tickets another, each
  with only the groups that the work needs. This needs the reader over HTTP: over stdio,
  different `stdio_readers` in the file of a sandbox change nothing.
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
