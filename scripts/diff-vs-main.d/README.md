# diff-vs-main scenarios

`scripts/diff-vs-main` runs each `*.toml` here on main's build and on this
branch's, each on a fresh fixture, and prints what differs. Run it before a pull
request that changes a commit, lease, rights, sync or read path:

```sh
scripts/diff-vs-main                        # every scenario, origin/main vs the working tree
scripts/diff-vs-main kept-envelope-read     # one scenario
scripts/diff-vs-main --head some-branch     # a revision instead of the working tree
scripts/diff-vs-main --reproduce            # each scenario with an [origin] on the older PR head it came from
eval "$(scripts/s3-fixture env)" && scripts/diff-vs-main --storage s3   # RustFS, scenarios without events
```

It exits 1 on a difference that the scenario does not declare in `expect`, and on
an event that never fired. `--keep` keeps the fixtures (under
`/dev/shm/fyrr-dvm-<uid>/`), `--json FILE` writes every record, `--no-build` reuses
the last binaries. A default run takes about 20 minutes, most of it the two
builds.

The base checkout is `target/diff-vs-main/base` (and `--head REV`'s is
`target/diff-vs-main/head`), each with its own `target/` of several GB; mbx shares
the compiled dependencies, so a rebuild there is quick. `target/diff-vs-main/bin`
keeps links to the binaries of the revisions the last run used. Delete
`target/diff-vs-main` to reclaim the space; it holds nothing else.

## What it compares, per step

- `exit`, `report` (stdout, JSON lines) and `messages` (stderr without timing
  telemetry);
- `state.head` and `state.history`: the content sequence and Lance version, then
  each publication with its rows, files, deletion files and envelopes
  (`env:source/kind/sequence/rejection`);
- `state.objects`: the control objects of the namespace (envelopes, cursors,
  policy, identity, members), without the dataset and the publications;
- `state.status`: `writer status`;
- `state.rows`: every document the stdio user may read, as
  `source/root: revision text-digest`, listed by `reader serve` over MCP;
- `request METHOD OUTCOME OBJECT`: the storage requests of the step's process
  tree from `FYRR_OBJECT_STORE_DIAGNOSTICS`, by method, outcome (`ok`,
  `not_found`, `not_modified`, …) and object, and their sum by kind
  (`requests by kind GET envelopes`).

`state.*` is read with main's binary on both sides, so one reader judges both.
Run identifiers (UUIDs, publication and holder IDs, random hex such as data file
names and digests in object names, times, Lance's full-text part numbers) are
normalized; durations and byte counts of reports are `{n}`. A `sha256:` digest of
content, such as a revision, is compared as it is. A step name used twice is
compared as `name (2)` the second time.
The test providers of the head checkout run on both sides: they are part of the
scenario.

## Format

```toml
[origin]                      # where the scenario came from (for --reproduce)
pr = 835
base = "292c345f"             # main of that time
head = "e9a1072e"             # the PR head the review probed
finds = [{ match = 'regex over a difference line', why = "..." }]

[fixture]
documents = 8                 # sources/N.txt of `allowed` and `denied`
namespace = "diff-fixture"
publish = true                # commit the local files first
incremental = "row_error = 100\n"      # more keys of the `incremental` source
config = { all = "# fyrr-test-envelope-bytes = 16\n", commit = "" }  # prepended per host
append = "\n[reader.http]\nlisten = '127.0.0.1:{port}'\n"           # appended to every host
env = { FYRR_TEST_KEY = "..." }        # more environment for every process

[[expect]]                    # a difference this scenario allows
match = '^writer maintain \| request GET ok envelopes/'
why = "the branch reads each envelope once"

[[step]]
name = "writer maintain"
host = "commit"               # worker (default: has the source files) or commit
run = ["writer", "maintain"]  # the CLI; `bin = "reader"` for the reader-only build
input = { epoch = 1, content = [...] }   # input.json of the `incremental` test provider:
                              # keys in crates/fyrr/tests/providers/fyrr_test_providers/incremental.py
files = { "sources/0.txt" = false }      # write (a string) or delete (false) fixture files
storage = [{ do = "replace", target = "envelopes/env:allowed/content/", pick = "last", bytes = "half" }]
record = ["revisions-seen.json"]         # fixture files the provider writes
snapshot = true               # false skips state.*
snapshot_parts = ["history", "settings", "objects", "rows", "status"]  # parts of state.* (default all)
timeout = 600                 # seconds before the step's process is killed
requests = true               # false: requests depend on time; "local": only on local storage
gate = { storage = [...] }    # at the provider's gate-ready: change storage, then gate-go
events = [
  { phase = "after", method = "PUT", path = "/head\\.json$", body = "1970-01-01", nth = 1,
    do = "run", steps = [ { host = "commit", run = ["writer", "commit"] } ] },
]
```

An event matches a request of the step's own process tree by `method` (a regex),
`path` (a regex over the normalized object name, such as
`namespaces/diff-fixture/envelopes/env:incremental/content/1/0.json`), `phase`
(`before`, the default, or `after` the store answered), `body` (a substring of a
JSON object's body) and `nth` (the nth such request, default 1); `after_gate`
counts only after the gate. `do` is one action or a list of them:

| `do` | What happens while the request waits |
|---|---|
| `delete` | the object goes away (`target`, else the matched object) |
| `replace` | it is written again: same bytes (`bytes = "same"`), cut in half (`"half"`), garbage (`"invalid"`), or with JSON fields `set = { "lease.expires_at" = "1970-01-01T00:00:00Z" }` (`*` for every list item) |
| `recreate` | it is deleted and written again with the same bytes and a new version |
| `crash` | the requesting process gets SIGKILL |
| `fail` | the store refuses the request (`after`: it happened, the reply is lost) |
| `sleep` | `seconds` pass |
| `run` | `steps` run to the end, such as another process taking the lease |

A lease takeover is `replace` with `set` on the lease's `expires_at`, then `run`.
Storage changes are made the way fyrr's local store makes them (a staged file with
a new version tag, renamed under the object's lock), so events need local
storage. An HTTP scenario starts a process with `background = "name"` (`run`,
`ready = "/readyz"`), sends `http = { method, path, body, headers }` steps to it
(`$VAR` in headers expands; `server = "name"` picks one of several, `settle =
seconds` counts storage requests that long after the answer), and ends it with
`stop = "name"`.
