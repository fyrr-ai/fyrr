# diff-vs-main scenarios

`scripts/diff-vs-main` runs each `*.toml` here on main's build and on this
branch's, each on a fresh fixture, and prints what differs. Run it before a pull
request that changes a commit, lease, rights, sync or read path:

```sh
scripts/diff-vs-main                        # every scenario, origin/main vs the working tree
scripts/diff-vs-main kept-envelope-read     # one scenario
scripts/diff-vs-main --head some-branch     # a revision instead of the working tree
scripts/diff-vs-main --reproduce            # each scenario with an [origin] on the older PR head it came from
scripts/s3-fixture start && scripts/diff-vs-main --storage s3          # on the RustFS fixture
```

It exits 1 on a difference that the scenario does not declare in `expect`, and on
an event that never fired. `--keep` keeps the fixtures (under
`/dev/shm/fyrr-dvm-<uid>/`), `--json FILE` writes every record, `--no-build` reuses
the last binaries. The runner builds the full binary for fixture setup and
snapshots. It also builds the standalone reader if a selected step specifies
`bin = "reader"`, including steps nested in storage changes, gates or events.
It uses Cargo's integration test target to enable the test clock and storage
diagnostics. It does not run the configuration test row.

The base checkout is `target/diff-vs-main/base` (and `--head REV`'s is
`target/diff-vs-main/head`), each with its own `target/` of several GB.
Each revision uses its own build helpers. Local Forge builds share cached
dependencies across checkouts. `target/diff-vs-main/bin` keeps local copies of
binaries built without the shared cache. Delete
`target/diff-vs-main` to reclaim the space; it holds nothing else. Runs in one checkout
take turns: they share its worktrees and binaries, so a second one waits for the
first. Each run deletes only its own fixture directory under
`/dev/shm/fyrr-dvm-<uid>/`; never delete that parent while runs may be going on.

## A binary cache shared by checkouts

With `DIFF_VS_MAIN_BIN_CACHE=DIR` (for example `~/.cache/fyrr-dvm-bins`), every
checkout on the host takes the binaries of a revision from `DIR/<full sha>/`, and
only the first run that needs a given variant builds it. A run builds missing
variants under the revision's lock. Each binary appears whole and read-only,
so an interrupted reader build leaves the full binary available. Runs that
use an entry share its lock while comparing the two revisions.

```sh
export DIFF_VS_MAIN_BIN_CACHE=~/.cache/fyrr-dvm-bins
scripts/diff-vs-main --prebuild origin/main   # cache both variants, then exit
scripts/diff-vs-main --prebuild origin/main http-query  # only the full binary
scripts/diff-vs-main --prune-cache            # prune it, then exit
```

A run ends by pruning the cache to the newest `DIFF_VS_MAIN_BIN_CACHE_KEEP` (6)
entries; an entry that a running scenario uses stays, whatever its age. An entry
leaves whole too: it is renamed to `.<sha>.gone.*` first, so a pruner killed
midway leaves no part of it under its SHA, and the next prune deletes the rest.
`--no-build` fails if a required variant is missing. A fresh full-only build
of the working tree drops its previous reader to avoid mixing builds.
The cache must be outside `target/diff-vs-main`, whose cleanup would delete it. The
working tree is never cached; it is built in its own `target/` as before.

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

By default each authorization check reads the head and API keys from storage
(`# fyrr-test-head-check = every`). To exercise the caches as shipped, use
`config = { worker = "# fyrr-test-head-check = held\n" }` as in
`reader-only-http`. The first setting in the file wins. After a publication,
use a strong request before testing what a cached request should see.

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

storage = ["local"]           # where it runs (default: local and s3)
history = "added"             # history shows the Lance versions each publication added, not
                              # their numbers, and no file counts
snapshot = false              # default `step.snapshot` for steps that omit it (default true)
# A step may also set `matrix` (list of step overlays, or `{ routes, cases }` Cartesian product),
# `{repeat:TEXT:N}` inside strings, and `input.content_gen` / `input.permissions_gen` /
# `input.members_gen` or `{ range, template }` generators inside `input`.

[fixture]
documents = 8                 # sources/N.txt of `allowed` and `denied`
namespace = "diff-fixture"
namespace_settings = "dense_partition_rows = 32\n"  # more keys of `[namespace]`
publish = true                # commit the local files first
sources = false               # no sources and no setup steps: a write API namespace
incremental = "row_error = 100\n"      # more keys of the `incremental` source
incremental_type = "incremental-unordered"  # its provider (default `incremental-test`)
reader = "concurrency = 1\n"   # more keys of `[reader]`
nprobes = 1                   # vector partitions to probe, or "default" to omit the setting
embedding = false              # omit the embedding table on every host
reader_live = false            # disable live query embeddings (default true)
mirror_max_bytes = 40000       # the reader's mirror budget (default 16 MiB)
config = { all = "# fyrr-test-envelope-bytes = 16\n", commit = "" }  # prepended per host
append = "\n[reader.http]\nlisten = '127.0.0.1:{port2}'\n"          # appended to every host;
                              # {port} = {port1}, {port2}, {port3}: free local ports
                              # {reranker} scores later candidates higher on the fixture server
                              # {unusable_jwks} serves an RSA key with an undecodable modulus
env = { FYRR_TEST_KEY = "..." }        # more environment for every process, with `{port}` as in `append`
keycloak = { users = 40, groups = 5, delay_ms = 20 }  # a fake Keycloak realm and [identity.directory] on every host
                              # `uncounted = 2`: the last 2 users are listed but not counted
fake = { script = "jira/fake_jira.py", source = "[[sources]] … api_endpoint = '{endpoint}' …" }
                              # a synthetic connector API of connectors/tests, and its source on every host
copy = true                   # a `copy` host: the commit host's configuration on storage of its
                              # own, at `$FYRR_DVM_COPY_CONFIG` for `run`; its requests show as `copy:<path>`
sibling = "diff-second"       # a `sibling` host: the commit host's configuration for another
                              # namespace on the same storage
unsynced = true               # `fixed` and `unconfigured` hosts: the commit host's configuration
                              # with the `incremental` source made `fixed`, and without it
git = { "a.py" = "pass" }     # a `git` host: a repository at `git/` with one commit of these files.
                              # Its steps run there without `--config`, with home and temporary
                              # directories and an environment of their own, on local storage only.
                              # Their requests to the worktree's index are named below its root; no
                              # event sees them, and `state.*` does not show that index. Edit its
                              # files with `files`

[[expect]]                    # a difference this scenario allows
match = '^writer maintain \| request GET ok envelopes/'
why = "the branch reads each envelope once"
required = true               # and needs: the run fails without it (so main against main fails)
                              # once the change is on main, its required expectations fail
                              # main against main: delete them after it merges

[[step]]
name = "writer maintain"
host = "commit"               # worker (default: has the source files), commit, copy, or git
run = ["writer", "maintain"]  # the CLI, with `$VAR`s; `bin = "reader"` for the reader-only build
connector = "base"            # the base checkout's connectors (Python) on both sides: an
                              # upgrade, with state the base wrote before the head runs
env = { FYRR_TEST_KEY = "..." }  # more environment for this step's process and its `$VAR`s,
                              # such as another key for `writer keys` between two requests
save = { URI = "hits.0.source_uri" }     # string fields of the JSON on stdout, as in `http.save`
stdin = { file_uri = "$URI" } # sent to the process as JSON, with `$VAR`s. Without it stdin is inherited
input = { epoch = 1, content = [...] }   # input.json of the `incremental` test provider:
                              # keys in crates/fyrr/tests/providers/fyrr_test_providers/incremental.py
files = { "sources/0.txt" = false }      # write (a string) or delete (false) fixture files
storage = [{ do = "replace", target = "envelopes/env:allowed/content/", pick = "last", bytes = "half" }]
record = ["revisions-seen.json"]         # fixture files the provider writes
snapshot = true               # false skips state.*
# A snapshot with history or settings makes its served publication ID
# available as $FYRR_DVM_PUBLICATION_N in later run arguments (N is its sequence).
snapshot_parts = ["history", "settings", "objects", "rows", "status"]  # parts of state.* (default all)
timeout = 600                 # seconds before the step's process is killed
want = { base = 1, head = 0 } # the exit code the step must end with (or `want = 0` on both sides)
                              # once the change is on main, a base exit of its own fails main
                              # against main: make it one `want` after it merges
requests = true               # false: requests depend on time; "local": only on local storage.
                              # `stop` and `writer maintain` steps default to false: background
                              # work and maintenance turns run by the clock
lookup_aliases = true         # compare lookup GETs after a fully warm publication (below)
ignore_messages = ["^writer_busy "]      # lines whose number depends on timing
ignore_requests = ['auxiliary\.idx$']   # request lines that background work makes at any moment
gate = { storage = [...] }    # at the provider's gate-ready: change storage, then gate-go
events = [
  { phase = "after", method = "PUT", path = "/head\\.json$", body = "1970-01-01", nth = 1,
    do = "run", steps = [ { host = "commit", run = ["writer", "commit"] } ] },
]
```

Use `lookup_aliases` for the first read of a new segment after `warm_ready`.
The mirror shares small index files with identical bytes. The comparison adds
one to the GET count for each new lookup path of at most 4 KiB that shares
its size and digest with a warm or another new lookup of the same kind.
`--json` keeps the physical requests and the alias counts separately.

With `fake`, the head's script of `connectors/tests` runs on both sides, a fresh
world for each; `{endpoint}` in `source` is its address. A step's
`fake = [{ op = "issue", args = { identity = 101 } }]` calls that method of the
world (`POST /fake/issue`) before the step runs, also in a step an event runs.
`env = { FYRR_TEST_GDRIVE_KEY = "service_account" }` in `fake` passes a field of
the script's first line, such as a key it made, to every process.
Set `request_log = true` in `fake` to compare the ordered calls returned by
`POST /fake/request_log` after each command. The fake must omit credentials.

With `keycloak`, the realm has users `u00000`… (`user-N@example.test`) and
top-level groups `g000`…, each with `children` child groups `g000c0`… (default
0) that have none of their own, user N in groups N % groups and 7N % groups;
each membership request is answered `delay_ms` late (default 0), each read of a
group's children `group_delay_ms` late (default 0), and the service pulls every
`sync_interval` (default `"15m"`). Set `token_seconds` to a positive integer
to use a service account. The fixture advertises that lifetime in seconds,
accepts only the most recently issued token and counts exchanges under
`keycloak.POST token`. Without it the writer uses a fixed bearer token.

A step's
`keycloak_events = [{ path = "/users/u00012/groups$", nth = 1, do = "remove",
user = "u00012", group = "g002" }]` changes the realm (`remove`; with
`after = true` once the request is answered), answers 500 (`fail`), lists a
user's first group twice on its page (`duplicate`) or answers `seconds` later
(`delay`) at the nth Keycloak request whose admin path matches, and at the
`times - 1` matching requests after it (default `times = 1`): a pull tries a
failed request 3 more times, so `times = 4` fails it. One with
`optional = true` may never fire, such as one for a user that a failed pull
never reaches. Each step records its Keycloak requests
by kind (`keycloak.GET user groups page`) and how its membership reads overlap:
`keycloak.users in flight`, the most users whose reads (first request to last
answer) overlap, and `keycloak.lead`, the most earlier users, in user order, not
yet answered when a user's reads start. An `expect` can pin a bound on them. The
snapshot compares the served principals and their groups (`state.identity`)
instead of `state.rows`.

An event matches a request of the step's own process tree by `method` (a regex),
`path` (a regex over the normalized object name, such as
`namespaces/diff-fixture/envelopes/env:incremental/content/1/0.json`), `phase`
(`before`, the default, or `after` the store answered), `body` (a substring of a
JSON object's body) and `nth` (the nth such request, default 1); `after_gate`
counts only after the gate; one with `optional = true` may never fire, such as
one on a side that refuses the command before any request. `do` is one action or a list of them:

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

The `events` of an HTTP step (`http`, `parallel`) are armed on its background
server when the step starts, in place of those it had, and count its requests
from then on; what fired is recorded by the server's `stop`.

Steps an event runs (`run`) run while the outer process waits in the request that
fired it, and that process keeps renewing every lease it holds. So:

- To run something *between two turns* of a process, attach the event to the head
  write that releases its lease: `{ phase = "after", method = "PUT", path =
  "/head\\.json$", body = "1970-01-01" }`. A `body` such as `'"epoch": 3'` also
  matches renewals and publications inside a turn.
- A nested step that waits for a lease the outer process holds (a `namespace
  delete`, a commit) waits until that lease expires, if ever; give it a `timeout`
  above 200 s, or end the outer process's lease first. A nested step that runs
  longer than 60 s gets a warning in the log that says so.
On local storage the changes are made the way fyrr's local store makes them (a
staged file with a new version tag, renamed under the object's lock) and requests
are seen through its test observer. On S3 each process gets its own proxy in
front of the RustFS fixture: it sees every request's method and object, fires the
events, and the changes are signed requests to RustFS.

## HTTP steps

A process that keeps running starts with `background = "name"`, `run`, `port` (1,
2 or 3: which `{portN}` it listens on) and `ready` (a path that answers 200, or
`{ method, path, status, field }`). An optional `field` names a boolean in the
JSON response that must be true. The process ends with `stop = "name"`, which records its
exit and messages, and with `requests = true` the requests of its whole life,
background work included; its HTTP steps compare their own requests anyway.

```toml
http = { method = "POST", path = "/v1/namespaces/diff-fixture/documents",
         headers = { Authorization = "Bearer $FYRR_TEST_WRITE_KEY" },
         body = { upserts = [{ id = "a", text = "a", vector = { "$vector" = 0 } }] },
         server = "writer",   # which background process (default: the only one)
         settle = 0.3,        # seconds of storage requests to count after the answer
         timeout = 10,        # no answer by then is recorded as "timed out"
         retry = 50,          # a 503 `busy` is sent again up to 50 times
         repeat = 99,         # synchronous HTTP step only, record each response and its reads in order
         want = 200,          # any other status fails the run
         metrics = { port = 3, prefixes = ["fyrr_reader_filter_mask_"] } }
http = { async = "A", ... }   # sent now; a later step `collect = "A"` records the answer
http = { async = "A", measure = true, ... }  # and the server's storage requests until it is answered
http = { ..., headers = [["Authorization", "Bearer a"], ["Authorization", "Bearer b"]] }  # pairs, in order
http = { ..., save = { LOCATION = "meta.location", VERSION = "meta.version" } }
http = { ..., response_headers = ["WWW-Authenticate", "Retry-After"] }  # recorded with the answer (null: absent)
http = { raw = "POST ... HTTP/1.1\nContent-Length: 2048\n\n{", hold = 0.5 }  # sent, then dropped
parallel = [{ ... }, { ... }]  # sent at once; answers in order
```

`http.repeat = N` sends a synchronous HTTP request `N` times inside one step;
step-level `repeat = N` expands a `[[step]]` into `N` sequential steps named
`<name> 1`..`<name> N` (or substituting `{n}` in `name`), running `storage`
only on the first iteration.

`$VAR` expands from the scenario's environment or a value that a previous step saved.
On a single synchronous request, `save` takes string fields from JSON
before normalization for use in later paths, headers and bodies on the same side of the comparison.
An array index starts at zero, as in `result.structuredContent.results.0.id`.
`{ "$vector" = n }` (or
`[n, dimensions]`) is the vector the Rust tests' `vector(n, 1024)` makes; `{host}`
in a raw request is the server's address. A step with `embeddings = "hold"` holds
every embedding call until a step with `embeddings = "release"`; `wait_held = N`
waits for N held calls and `sleep = seconds` waits, both before the step's action.
