# Context coverage by task

**Release open.** No installed task has passed yet. The replays below
measure individual checks in a source checkout.

## Installed tasks

The v0.3.0 release check requires an independent tester on a clean machine
using only release artifacts and public documentation. The tester writes
no code and never opens `examples/`. The local payment exercise requires
the Python runner example and is outside this check.
A custom runner, replay or synthetic client earns no credit. Record commands,
manual file edits, elapsed time and the result for each client and task.
More than one setup command fails the task. After a fix, repeat failed tasks
on a new clean machine.

| Task | Claude Code | Codex | Gemini CLI | Loom comparison |
| --- | --- | --- | --- | --- |
| 1. Install in one command and get a cited answer about the repository | Untested | Untested | Untested | Untested |
| 2. Find a definition and its callers | Untested | Untested | Untested | Untested |
| 3. Save a lesson about a function and recall it after a rename | Untested | Untested | Untested | Untested |
| 4. Fail a test, fix it and get the fix offered in a later session | Untested | Untested | Untested | Untested |
| 5. Kill the client and continue in a different client | Untested | Untested | Untested | Untested |
| 6. Send a finding to someone who cannot read one source and verify it stays hidden | Untested | Untested | Untested | Out of scope |
| 7. Answer a ticket using a company source outside Git | Untested | Untested | Untested | Out of scope |
| 8. Delete a finding and remove the installation | Untested | Untested | Untested | Untested |

For tasks 3, 5 and 8, use two linked Git worktrees of the same repository
under one user. Resume in a different client in the other worktree. Delete
the original linked worktree and restart the receiving client. Verify that
shared memory survives, results match the receiving worktree and changed
code suppresses stale advice. Check that a separate clone stays isolated
and removing one setup leaves the other working. Record any extra setup
commands.

Use the current Loom release and its installer on the same machine and
repositories for tasks 1–5 and 8. Report where Loom performs better.
Engram remains untested without early access.

## Replay results

The full and reader-only builds agreed on all 3,448 rows in each replay.
Both replays exited 2. The held-out run added nine passes across three
six-line windows. Each passed native text lookup, fyrr text lookup and
fyrr freshness. None earned syntax or
reference credit. The other 138 file reports were unchanged.

The explicitly selected GitHub fixture tree admits all 141 paths. With
no `code_paths`, the legacy filter still admits only 31. Neither result
measures parser coverage.

| Replay | Passed | Failed | Untested | Unavailable |
| --- | ---: | ---: | ---: | ---: |
| Offline at [`c081f2b0c`](https://github.com/fyrr-ai/fyrr/commit/c081f2b0c6e0a29a4415cc611f41ce07e2889459) | 750 | 0 | 2,341 | 357 |
| With held-out windows at [`52254d936`](https://github.com/fyrr-ai/fyrr/commit/52254d936557867fc0feee2d5150065bb80194de) | 759 | 0 | 2,332 | 357 |

## Reproduce from the repository root

Use the [development builds](../../../CONTRIBUTING.md#building) with
ripgrep and uv. Supply a full executable in `FYRR_BINARY`. Set
`FYRR_READER_BIN` to an absolute reader-only executable for the second
deployment. Empty and unset both look for `../reader/fyrr` relative to the
full executable's directory. Without either, only the full build runs.
An explicit missing path or directory stops the run before publication.
Both locked environments are required. The runner imports the grammars
from the connector environment and the HTTP client from the client environment.

```sh
export FYRR_BINARY="${FYRR_BINARY:-$PWD/target/debug/fyrr}"
export FYRR_READER_BIN="${FYRR_READER_BIN:-}"
mkdir -p target
(cd connectors && uv sync --locked --all-extras)
(cd clients/python && uv sync --locked)
p=examples/software-factory/parity
connectors/.venv/bin/python "$p/run_matrix.py" --binary "$FYRR_BINARY" >target/matrix-offline.json
connectors/.venv/bin/python "$p/run_matrix.py" --binary "$FYRR_BINARY" --held-out >target/matrix-held.json
(cd connectors && uv run --locked --all-extras pytest ../examples/software-factory/parity)
(cd clients/python && uv run --locked pytest ../../examples/software-factory/parity)
```

Run the replay commands separately in a shell that stops on nonzero exit.
Only `--held-out` needs network access after setup. A failed check or
disclosure blocks release (exit 1). Open evidence alone returns 2.
Only all passed returns 0. The inventory digest rejects missing or renamed
rows. Inspect `rows` for owner, counterexample, status and metrics, `files`
for coverage, and `readers` for timings, storage operations and observed
HTTP errors by status.

## Frozen inputs and integrations

- [fyrr CI binaries for both replays](https://github.com/fyrr-ai/fyrr/actions/runs/53124424157).
  Both development builds report 0.2.1. The published v0.2.1 binaries
  lack the worker commands. Extractor `ts-7`, Python 3.13.15, ripgrep 16.0.0.
  Each main deployment uses a full writer with background
  maintenance disabled, two synthetic readers and a trusted administrator.
  Both builds recorded zero reader HTTP 429s and zero reader object-store
  writes, including the separate quota deployments. The held-out run
  recorded 7,069 reader GETs on the full build and 7,070 on reader-only.
  The report includes the full binary digest, text corpus bytes and elapsed
  seconds. There is no model. Ongoing costs remain unknown.
- [Loom code index](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/code-index/overview.md),
  [operations](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/code-index/operations.md)
  and [handoffs](https://github.com/ClickHouse/loom/blob/8b39da867e4d47e8aa159c38d716a8bdaf17ac18/docs/features/plans-and-handoffs.md)
  at the 2026-12-29 commit. Target coding MCP, fast and listed compiler tiers,
  SQL statements, Python/shell/host islands, PR history, graph and coverage,
  recording and briefs. Claude Code and Codex plugins 1.2.839, Gemini extension 1.4.1.
- [Engram study](https://engineering.atlassian.com/blog/engram-memory-for-coding-agents)
  (2026-12-17) and [EAP plugin](https://github.com/atlassian-labs/atlassian-agent-plugins-beta/blob/d1356c9b621901ae4564c0fc712f5211a89a6043/docs/plugins/memory/README.md)
  0.1.1 (2026-12-09), TWG 1.3.7 upload and recall on connected GitHub or
  Bitbucket. Gemini automation is unconfirmed. The release replay leaves both
  alternatives and live clients untested. The [optional Loom replay](LOOM.md)
  reports offline discovery and literal lookup separately. Target Claude Code 2.1.358,
  Codex 0.180.0 and Gemini CLI 0.74.1. No vendor scores enter the matrix.

## What counts

[Languages](languages.tsv) expands each path and edge independently. The
compiler column describes Loom. A dash in edges means text only. Source
samples test literal visibility. [Held-out inputs](held_out.tsv) pin whole-file
SHA-256 and one six-line window starting at the labelled declaration per repo.
Discovery tests only these paths with prose, code and `code_paths = ["*"]`
in the disposable tree. The JSON also records the legacy selection. Native
fixed-string line lookup runs first. Both identities must find the literal
and fetch its revision-checked excerpt (two hits, 512 characters, lexical
only). A private duplicate tests search and fetch denial including metadata.

Of 138 offline texts, 57 parse and 81 fall back to text. Adding the
three windows gives 58 parses and two partial files (Click and TypeScript).
Unsupported grammar fallback has a reason and earns no syntax or resolution
credit. The Helm fixture parses as YAML. Its template expression and the
three windows have no structural labels. Null means unmeasured.

- Fifty-six paths round-trip through [code publication](../code_publication/README.md)
  with a multibyte comment before the declaration. Both versions must match
  the qualified name, signature, kind, UTF-8 bytes and lines. Syntax
  is scored beyond discovery and text for `a.pyw`, `a.ipynb`, `a.js`, `a.mjs`, `a.cjs`, `a.jsx`,
  `a.go`, `A.java`, `A.cs`, `A.kt`, `A.kts`, `a.php`, all 24 C, C++, Scala,
  Swift, Ruby, Lua and shell paths, and fourteen more paths. These cover functions
  in Vue, Svelte and Astro, a SQL table, a Terraform variable, two HCL
  assignments, a Make target and a Docker stage. The expected component
  ranges exclude tags and fences. Also check a Markdown heading, a workflow
  job and the Kubernetes resource `job`. Its label value `Needle` tests text
  lookup only. In `query.py` and `query.sh`, check the SQL relation name
  inside the literal. Neither table reference earns resolution credit.
  The notebook variant inserts a separate `# π` source string and a physical
  CRLF before the definition. Its span must match the original JSON bytes.
  The frozen `include/a.h` contains only
  `int Needle() { return 1; }`. Both passes use a `cpp` language override
  for that path. The plain `a.h` uses automatic detection.
- Check freshness on all 138 local texts, including 81 text fallbacks.
  The three public windows stay untested offline. With `--held-out`,
  all 141 paths go through the same publication. One reader opens each
  original and loses access before any content changes. Move each path
  under `č/` and replace its labelled literal with `Moved`. The other reader
  must reopen the changed bytes at the current pin, find the old path
  absent and get no answer for either path at the previous pin. The
  revoked reader must still get no answer. After removal, check both
  pins and confirm each deletion with a strong admin fetch in the original
  namespace. A miss fails that file's freshness row. These checks give
  no syntax or reference credit.
- Two repositories share a path. Native Python AST controls also check
  the notebook definition and use spans. Only the definition earns fyrr
  syntax credit.
- For `repo.add`, give upstream, fork and a branch separate publication
  directories. Upstream and fork must reject each other's pins for both
  fetch and search. Removing the branch blocks both its saved and current pins
  while upstream and fork stay readable.
  For `overlay`, edit the workspace file after publication. Using the frozen
  published pin, Ann and Ben must each fetch the original bytes and find
  no search hits for the local edit (`draftonly`).
  For `index_status`, reject both an unknown revision and a known revision
  with an unrendered `lib.rs` as partial scans. Each must leave the last
  completed generation at stage `scan` and block reads.
  For `refresh`, lose the reply after the first of two writes. Stage `write`
  must block search and fetch for both generations. For `reindex`, verify
  the same status and read restrictions immediately after reopening the
  journal and again just before the retry writes the dependency.
  Check both files after repair. For `shipping`,
  a separate local source with a minimum event on its grant must refuse
  reads until it has the complete tree. This tests the adapter locally.
  Remote replication, `repo.add_branch`, `repo.remote_branches`,
  `repo.set_source`, `repo.set_documents`, `repo_group.*`, `coverage`,
  `index_errors`, `recent_commits`, `changed_paths`, `coverage.watch`
  and `coverage.unwatch` remain untested.
- [Compiler fixtures](../code_scip/README.md) label every call site in 17
  files. A separate shell sample checks syntax alone. Clang 21.1.8 and
  Go 1.27.3 excerpts cover function references. The Go `embed` row checks
  the two type references from `Client` through `Alias` to `Worker` and
  the promoted call to `Worker.Retry`. The `implement` row checks the
  compiler's two value method sets against `Runner` by identity and byte
  range. `Client` satisfies it through `Worker.Retry`. `Decoy` embeds the
  same alias but shadows the method with a different result type.
  Dispatch through `Runner` must stay uncertain.
  The `a.c/include` row reuses the C17 files in the current reader view.
  Clang 21.1.8 must link the name inside the quotes in
  [meter.c](../code_scip/fixtures/matrix/meter.c) at UTF-8 bytes [10, 17)
  to the entire [meter.h](../code_scip/fixtures/matrix/meter.h) at [0, 18).
  Only this file link counts. The declaration and calls to `retry` are
  separate. The `a.h` and C++ include rows remain untested.
  In [orders.cpp](../code_scip/fixtures/matrix/orders.cpp), the `a.cpp`
  `inherit` row checks the definitions of `Child` and `Service` and the
  base mention in `struct Child : Service`. The `override` row checks
  `Child::retry(int)` against `Service::retry(int)`. The `double` overload
  and the static methods on `Client` cannot satisfy that check. Each row
  requires exactly one relationship with matching Clang USRs and UTF-8 byte
  ranges in the existing reader view. Neither adds a call or reference.
  Both virtual calls and the call through `saved` must stay uncertain.
  Other C++ extensions receive no credit for these checks.
  The Rust `use` and `impl` rows share one additional test publication.
  Each reader fetches [lib.rs](../code_scip/fixtures/dispatch/lib.rs) and
  [worker.rs](../code_scip/fixtures/dispatch/worker.rs) at the same pin
  (391 bytes, two access checks and two file fetches). The `use` row checks
  all 12 edges in `lib.rs`. Both names in `pub use worker::{retry as rerun, …}`
  and the call `rerun()` reach the free function. `Worker::retry` is a method
  value. For `impl`, match the four SCIP references in the two headers to
  the trait and the respective receiver, `Worker` or `Backup`. Tree-sitter
  identifies the method inside each block. Check the visible definitions by
  full compiler symbol and UTF-8 byte range. Both rows require `service.retry()`
  on `&dyn Retry` to stay uncertain. These checks cover only this pinned
  build and leave the separate Rust `resolved` sample unchanged.
  The Python `inherit` and `override` rows check each base reference,
  the receiver and the selected method value in `methods()`. Both require
  `svc.run(order)` to remain uncertain despite its static `Service.run`
  symbol. These rows cover single inheritance in this fixture.
  SCIP fixtures also cover module and parameter references. Both readers
  return the source bytes used for scoring. Each file must reopen at the
  publication pin as one complete record matching the expected bytes.
  A refusal or mismatch sets `source_verified` to false and blocks release.
  The replay marks `a.py/read` as failed for the settings fixture,
  `a.ts/read` for the palette fixture, `a.ts/override` for the direct
  method fixture and `scip_ingest` for other reference fixtures.
  Skipped checks stay untested. The resolved rows include all exact edges,
  even at unexpected sites. Check the project, target file, byte spans and kind,
  including the renamed import in both Rust builds. Every unconfirmed
  invocation must stay uncertain. Precision and recall give correct over
  returned and expected exact edges respectively. `unknown` counts missing
  labels. No other dialect inherits a score.

  | Row | Companion | Confirmed calls / sites | Non-call references | Precision | Recall |
  | --- | --- | ---: | ---: | ---: | ---: |
  | `A.java` | `Orders.java` | 2/3 | 0 | 2/2 | 2/2 |
  | `A.cs` | `Orders.cs` | 2/3 | 0 | 2/2 | 2/2 |
  | `A.kt` | `Orders.kt` | 2/3 | 0 | 2/2 | 2/2 |
  | `A.scala` | `Orders.scala` | 2/3 | 0 | 2/2 | 2/2 |
  | `a.swift` | `orders.swift` | 2/3 | 0 | 2/2 | 2/2 |
  | `a.php` | `orders.php` | 1/2 | 0 | 1/1 | 1/1 |
  | `a.lua` | `orders.lua` | 1/2 | 0 | 1/1 | 1/1 |
  | `a.rb` | `orders.rb` | 0/2 | 0 | n/e | n/e |
  | `a.sh` | `orders.sh` | n/e | 0 | n/e | n/e |
  | `a.c` | `meter.c` | 1/2 | 1 | 2/2 | 2/2 |
  | `a.cpp` | `orders.cpp` | 2/5 | 1 | 3/3 | 3/3 |
  | `a.go` | `client.go` | 3/4 | 8 | 11/11 | 11/11 |
  | `a.rs` | `src/lib.rs` | 3/4 | 9 | 12/12 | 12/12 |
  | `a.py` | `service.py` | 1/3 | 14 | 15/15 | 15/15 |
  | `a.ts` | `app.ts` | 2/5 | 8 | 10/10 | 10/10 |
  | `a.tsx` | `form.tsx` | 1/2 | 1 | 2/2 | 2/2 |
  | `a.js` | `worker.js` | 1/2 | 1 | 2/2 | 2/2 |
  | `a.jsx` | `panel.jsx` | 1/2 | 1 | 2/2 | 2/2 |

- The `a.py` `import` row checks 14 named `from` imports against
  [py.scip](../code_scip/fixtures/matrix/py.scip) from scip-python 0.6.8.
  It reuses the nine files already fetched for Python (2,004 bytes).
  All nine need matching compiler coverage. Each clause needs both its
  module and name occurrences, including the alias in the name span.
  Nine references match the exact UTF-8 byte ranges, target files and
  full symbols (9/9 precision and recall). SCIP reports `service.retry`
  for three fallback imports from `alternate` and two imports through
  conditional re-exports in `compat.py` and `api/service.py`. None of
  those five may produce a reference. All 12 uncertain calls must stay
  uncertain. This checks only these named imports. It gives no credit
  for plain `import`, star imports or general Python import resolution.
- The `a.py/read` row checks two imported receivers in [client.py](receivers/client.py).
  In `batch`, `settings` is the receiver of `settings.max_rows`. In `renamed`,
  the alias `config` serves the same role. Both must point to `alpha.settings`
  in the first revision and `bravo.settings` in the second (4/4 precision
  and recall). Match the visible references by project, path, unique owner,
  UTF-8 byte ranges and full compiler symbols. Require SCIP ReadAccess on
  each receiver, import clause and module. The attribute must be returned
  directly or as a direct tuple element. The local parameter keeps its own
  target. Annotations, stores, deletes and calls earn no credit. All three
  invocations per revision stay unresolved. The check does not resolve
  `max_rows` or establish general Python read coverage.

  Each reader reopens three files (483 bytes) per revision. In total,
  the evaluator made 16 extra HTTP requests per build (two write keys,
  two publications, six access checks and six file fetches). We measured
  52 reader object-store GETs during those requests on each build.
  Across the offline replay, compared with `77ce2b318`, GETs rose from
  6,941 to 6,994 on the full build and from 6,951 to 6,992 on reader-only.

  To reproduce the [pinned indexes](receivers/sha256.json), use the three
  Python files and `env.json` in an empty `/workspace` with scip-python
  0.6.8. Run `scip-python index --project-name service --project-version 1
  --environment env.json --output alpha.scip`. Replace both occurrences of
  `from alpha` with `from bravo` and repeat with output `bravo.scip`.
- The web `import` rows check two [scip-typescript 0.6.2 builds](../code_scip/README.md)
  of the same eight files. In each build, check both names in the
  [re-export](../code_scip/fixtures/matrix/public.ts), the local import,
  caller, UTF-8 byte ranges, edge kind and full target symbol. TypeScript
  uses `send as rerun` and also takes `rerun` as a value. TSX, JavaScript
  and JSX import `send` directly. Only `public.ts` changes. Each reader
  reopens all eight files at the new pin (1,134 bytes, eight access checks
  and eight file fetches). Seven references move from `generated.ts` to
  `rebound.js`. All five direct calls lose confirmation because the new
  module reassigns `retry`. Each call token must still have the new static
  symbol. Callbacks and the two TypeScript method calls stay uncertain.
  The scores count edges across both builds, including uncertain calls
  and the shared re-export in each row. TypeScript checks 18 edges and
  each other dialect checks 10. Only these named fixtures earn credit.
- The `a.ts/inherit` row reuses both builds of [app.ts](../code_scip/fixtures/matrix/app.ts).
  Check that `Child` extends `Base` and that `Base` implements `Service`.
  Match six visible declarations, six references with their owners, two
  uncertain calls and two static SCIP symbols per build by UTF-8 byte range.
  In `start`, the receiver `child` has type `Child` and `child.retry` names
  the `Base.retry` group. The interface call `svc.retry` names `Service.retry`.
  Neither call selects a runtime target.
- The `a.ts/override` row checks only a direct instance method in
  [two builds](../code_scip/fixtures/ts_override). For each revision,
  reopen both `base.ts` and `caller.ts` with Ben’s access and match their
  bytes to the pinned SCIP and TypeScript checker inputs. Match exactly
  one override pair per build by project, path, owner, full symbol and
  UTF-8 byte range. Only the re-export changes. `Derived.run` at [122,125)
  must move from `Alpha.run` at [94,97) to `Bravo.run` at [169,172).
  Reject extra pairs, including static methods and overloads. All five
  invocations must remain unresolved. Overload selection, runtime dispatch
  and other extensions remain untested by this check.
  Each reader reports `ts_override_fixture_http` separately. Expect 12
  fixture requests across both phases (two write keys, two publications,
  four access checks and four file fetches covering 2,162 bytes).
  These requests are part of the replay. They do not measure ongoing
  service costs or add a production storage path.
- The `a.ts/read` row checks one [palette build](../code_scip/fixtures/ts_values)
  from scip-typescript 0.6.2. Each reader opens `paint.ts` and `colors.ts`
  at one additional publication pin (573 bytes, two access checks and two
  file fetches). Both files must match the build, including the revision,
  compiler configuration and package manifest.
  Only a whole variable initializer or a direct element of a returned array
  qualifies, with at most one property lookup. In `sample`, two uses of
  `shade` and one of `palette.dusk` reach `dusk`. The object and property in
  `ink.hue` count separately. Match exactly five cross-file references by
  project, file, owner, UTF-8 byte ranges and full compiler symbols (5/5
  precision and recall). Imports, type queries, writes, compound expressions
  and other unlabelled references earn no credit. This fixture leaves
  general TypeScript read coverage, other extensions and JavaScript untested.
- For `callers` and `callees`, walk every definition in both directions,
  including those with no expected calls. Compare the caller, call token
  and target by file and UTF-8 byte range for each direct result. Report
  failures by call site file. Both Rust builds have
  four calls. Changing the import moves only `rerun` to `b::retry`.
  Go has two package calls and one call through the embedded alias.
  Two TypeScript calls and one each in TSX, JSX and JavaScript reach
  `generated.ts` through the re-export. Python has three calls from functions,
  including two on one line in `api/m.py`. Two more in `rebound.py` have no
  enclosing function and appear only on incoming walks. Imports, dynamic
  dispatch and reassigned functions earn no call credit.
  In both Rust builds, `scip_ingest` checks the fetched bytes of `src/extra.rs`
  against the fixture. The file must lack compiler coverage but retain one
  unresolved call to `other` at UTF-8 bytes [13, 18).
  It rejects the original artifact against the edited bytes at the same
  build stamp. For `contract`, link the TypeScript client to the Python
  handler only with the pinned OpenAPI digest and matching builds. Without
  the contract, the two `retry` definitions yield no cross-project edge.
  Revoke either endpoint or the schema, or change either dependency stamp.
  Each case must remove the edge. Ruby and shell only score call detection.
  Both sites in each file must have unknown targets.
  Examples, verification, registrations and path guards remain untested.
- [History](../code_history/README.md) follows `účtuj` from `src/účtuj.py`
  to `src/pay.py`. For `history` and `symbol_history`, compare path and
  symbol timelines and branch applicability. Only Ben sees the private
  incident. Ann's answers stay identical after the proposal branch is
  deleted and the incident is indexed. For `why`, retain the closed
  review's double-charge warning and leave causality open. For `pr_check`,
  only the literal proposal match is a possible duplicate. For
  `backport_gap`, the trace shows an affected `stable` branch and a
  default-branch fix before a later cherry-pick links the two. For
  `catch_up`, the cutoff is a publication pin. Both lookups reject a
  stale pin and a fresh trace adds only the backport. No date filtering,
  line blame, bisect ranking, build attribution, context packs, review
  briefs, conventions, bulk backport checks or setting facts are scored.
- [Symbol lookup](../code_symbols/README.md) uses extracted declarations
  in a closed namespace. `symbol` returns both complete `B.run` signatures
  and ignores a comment decoy. `outline` checks declaration order, signatures,
  byte offsets and line bounds in a CRLF file. `enclosing` finds
  `outer.inner` under `outer`. For `read`, compare the exact pinned bytes,
  stop before a split UTF-8 character, reject an edited blob and check the
  4 KiB response limit across two pages. `file_selection` runs the GitHub
  tree filter over extensionless and Kotlin paths, excludes generated
  files and checks repository isolation through HTTP. Grep, file listings,
  maps, traces, uses, previews, ranked search, patterns and calibration
  remain untested.
- [Tasks](tasks.tsv) require the opposite of the named failure. Replay
  shared overlap and unrelated questions, saved references after incident
  revocation, correction and withdrawal. A [private finding](../task_memory/README.md)
  remains readable by Ann alone even when Ben joins the assignment.
  On `main` after a simulated merge, neither Ann nor Ben can read it.
- For `scoped-recall`, publish five readable [failure hints](../error_recall/README.md).
  Vary one field at a time across four decoys by changing the repository,
  path, symbol or tool (check ID). Only the match may reach
  [ranking](../recall_quality/README.md) and [startup](../startup/startup.py).
  Check its fix, exact excerpt, link and pinned reference. For `follow-up`,
  repeating the unchanged failure must leave the lookup count at one,
  fetch no evidence and return no hints. An explicit
  startup fetch reopens the reference until Ann loses access.
- Each active reader executable runs [`fyrr context`](../../../docs/cli.md#fyrr-context)
  against its own HTTP service. `ask` checks the exact excerpt and reference.
  For `verify_citations`, `context read` returns the original passage, then
  `changed` after an edit and `unavailable` after revocation. Once the strong
  read sees the revocation, the same question must return no hits. For
  `cursor`, join both pages of `č/návrh.md` exactly and reject the saved
  cursor after renaming the document to `č/plán.md`.
- [Impact](../code_impact/README.md) follows `service` through `bridge` to
  `app`. Revoking the bridge leaves only the direct `shop` path and reports
  `access_limited`. Check the serialized report and decoded evidence
  references for hidden hops. `edit_context` reopens the exact constraint
  and prior decision through the CLI. `tests_for` selects the app suite alone.
  For `coverage_claim`, only a synthetic execution hit matching both revision
  and build counts. Co-change alone and either stale pin leave coverage unknown.
  Diagram, test gate, test home and rename planning remain untested.
- [Code memory](../code_memory/README.md) binds a reviewed limit to `send`.
  `caller-lessons` checks the advice and denies lookup and startup recall
  after access is revoked. `linked-memory` follows a verified move only at
  the new path. Changing the dependency or replacing the function without
  verified continuity withholds the advice. Spec links and drafts remain untested.
- A [decision](../decisions/README.md) needs explicit approval. Reject a
  proposal and rank the approved guide above a newer finished task with
  the same context. Removing the task leaves the decision available.
  Revoking Ben’s guide access hides it from Ben alone. A rebase, a file
  rename at the same revision, or a revert that changes the cited passage
  invalidates the fix.
- [Extraction](../learning/README.md) rejects an unsupported claim that
  clearing a cache made a check pass. Review four evidence-backed lessons
  and replay all seven assignments twice in each arm. Check the frozen
  scores and both readers’ visible documents. The lessons cost 24 extra
  units over source plus events and earn no rollout.
- [Automatic learning](../auto_learning/README.md) stays off by default.
  Reject flaky and unapproved exports. Check the decision to retry at
  four, the `MAX_BATCH` convention and the failed batch of eight against
  the same private candidate. Keep the revision, path, limit condition and
  uncertainty. Ben needs explicit review to read the durable lesson.
- [Handoff](../handoff/README.md) sends opaque keys to separate runner
  callbacks. Check exact inbox contents and receipts before and after a
  retry, correction and acknowledgment. The runner resolves each pinned
  link through a live recall and [authorized history](../memory_admin/README.md).
  The old link returns only the original edit. Withdrawal closes both
  links and prevents resending. A pull after task closure returns only
  the new addressed item, without another recipient’s counts or history.
- [Check capture](../recovery/README.md) defaults to off. Reject extra
  fields and secret markers. The approved check exits with code 7 and
  leaves a validated failure within 4 KiB, without the transcript canary
  anywhere in the event store.
  In a separate attempt the check kills its runner with `SIGKILL` before
  acknowledgment. Only `started` and `check_started` survive.
  [Recovery](../cross_client_recovery/README.md) gives Ben the confirmed
  failure and citation without an authored note, flags the missing dirty
  patch and refuses both an unapproved attempt and a stale assignment.
- The [working brief](../working_brief/README.md) checks `turn`, `branch-primer`,
  `compaction` and `resume` against two branch goals and the confirmed failure.
  Reconstruct the runner from its assignment. Without a checkpoint, pickup
  still gives the failed check and recovery action. For `concurrency` and
  `brief-save`, race two writes, reconcile both dead ends after the conflict
  and reject a late edit. For `brief-history`, the runner records all three
  approved checkpoints in the [authorized history](../memory_admin/README.md).
  The recipient can identify the exact handed-off second version there.
  Branch itself keeps only the head and cancels delivery on the next save.
  Workstream listing, switching, forking, closing and reopening remain untested.
- [Review](../memory_review/README.md) counts a repeated submission once.
  Scoped recall returns the approved claim with its exact passage, withholds
  pending advice and drops the finding after source access is revoked.
  Inspection shows both contradictory claims with their citations and marks
  both uncertain. Neither passes scoped recall.
- An [operator](../memory_admin/README.md) with source and audience grants
  inspects a finding, pauses and resumes capture, then deletes the finding.
  Check denied controls and inspection separately. Audit the primary record,
  history and a registered file cache, and check that the cached copy is gone.
  Restore retired rows through HTTP, reopen the runner on the surviving
  ledger and purge before resuming. An active finding must be withheld
  during restore and readable again after reconciliation. Extending the
  deadline cannot revive an expired finding. Storage snapshots, external
  copies and cross-site retention remain open.
- The [evaluation protocol](../eval/PROTOCOL.md) supplies the frozen batch
  assignment and independent grader. Check a failed job, changed action,
  successful retry, unrelated error, duplicate feedback, ranking rollback,
  suppression and retention of a rare rule. The [combined answer](../task_context/README.md)
  must preserve exact code and confirmed progress with reopenable references,
  omit the old attempt, deleted incident, draft and private evidence, report
  stale and exhausted sources, and signal truncation at 128 bytes.
- The [quota replay](../load/README.md) runs 30 workers on five keys and
  one human on a sixth key against each reader build. Cold import, idle
  sync and a content update take 18 reader queries and eight simulated
  source requests, six after import. All authorized evidence must match.
  Revoking `team0` removes one result for each of six workers. The human
  and other workers make progress during the simulated CI HTTP 429
  backoff (`Retry-After: 2`). With all 40 REST requests already spent,
  one rejected bulk import must fail the wave explicitly without another
  REST request or reader query. In the native control, cold import
  exhausts the allowance after fetching 20 of 30 distinct principals.

Loom, Engram, live Claude Code, Codex and Gemini CLI, unsupported grammars
and the human pilot remain untested or unavailable. No planning, scheduling
or agent execution is scored.

For paired acceptance keep Git history, CI, exports and native resume. Freeze
grants, revisions, tools, model and budget per assignment. Rotate arms, split
cold and warm, hide answers, and charge setup, maintenance, retries, review
and abandoned jobs. Count calls through verified correction or 20 calls or
10 minutes, whichever comes first. Separate delivered, used and verified
evidence. Report repeated investigation per accepted change and accepted
changes per hour separately. Neither the 10× hypothesis nor throughput has
been tested here.
