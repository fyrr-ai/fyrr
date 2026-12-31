# Agent instructions

[CONTRIBUTING.md](CONTRIBUTING.md) is the contributor guide: build, layout,
verification and the rules every change follows (tests, contracts,
secrets, reader-only build, commits). Follow it; this file adds only what
agents must do on top of it.

## Protocol

1. Run `scripts/doctor` before the first work in a checkout.
2. Make the change. Code, comments, docs, commit messages and PR text are in
   English. Follow the [commit template](.gitmessage) and the
   [pull request template](.github/pull_request_template.md) when writing
   messages from the command line, too. To load the commit template in your
   Git editor, run `git config --local commit.template .gitmessage`.
3. Follow [Contributing: Verifying](CONTRIBUTING.md#verifying) for CI tiers,
   required checks and per-step summary reporting.

## Changes

- One small pull request per change (~300–500 lines where practical); merge
  each PR on its first green review rather than batching finished PRs or
  stacking deep unmerged branches. A stacked change says which PR it builds on.
- Write the least code that works: reuse what the codebase already has,
  delete rather than add, and add no option, abstraction or "for later" code
  nobody asked for. Leave no dead code behind.
- Before coding a performance or refactor change on a read, commit, lease,
  rights or sync path, check whether any write, revocation, deletion or
  visibility moment can happen later than on `main`; escalate that tradeoff
  before writing code instead of iterating across review rounds.
- fyrr is built on the Lance crates, pinned to one version in `Cargo.toml`.
  Before you build an engine feature, check whether that Lance version
  already provides it, and use it if so. If it does not, but a Lance change
  already merged upstream will, do not build it here: say so on the issue
  and stop. Bump the Lance pin only when the issue asks for it.
- Every object-store request is paid for. The storage budget tests in
  `crates/fyrr/tests/dense_path/storage_budget.rs` hold the reader and the
  idle writer to their request counts; raise a budget only on purpose, and
  never give an idle writer an object-store write.
- Measure on small namespaces unless the change is about scale.

## Keeping the repository lean

- Do not copy SDK unit tests (`OAuthToken`, `ConfigModel`, `ProfiledSettings`,
  `SubtreeScope`, `DelegatedSnapshot`, `File.render`, VTT parsing) into
  individual connector test suites. Test shared SDK mechanics once in
  `connectors/tests/test_{config,oauth_token,file_revisions}.py` and keep each
  provider suite focused on its API wiring and protocol edge cases.
- Keep JSON schemas single-sourced under `schemas/`: `connectors/src/fyrr_connectors/schemas/`
  symlinks them (verified by `test_contract_version.py`, and kept in sync with
  `.dockerignore` and `docker/Dockerfile`).
- Keep CI sharding declarative via `"shards": N` in `scripts/ci-cases.json`;
  do not commit static per-case shard lists.
- Write new tests at the lowest layer that proves the behaviour (unit / DST /
  `fyrr-test-support` before E2E subprocesses), reuse `fyrr_test_support::temp::TempDir`,
  `fyrr_storage::hooked::Hooked`, and `dense_path/harness/` helpers instead of
  rolling new mocks or manual `remove_dir_all` cleanup, and express large
  synthetic `scripts/diff-vs-main.d/` scenarios or `docs/figures.toml` tables
  declaratively (`content_gen`, `permissions_gen`, `matrix`, `http.repeat`,
  `keys`+`rows`) rather than committing raw dumps.

## Before you open a pull request

Show these in the pull request; reviewers check them first.

- Let hosted CI run `--quick`, full rows, shards and `mutants`. Locally run
  only targeted tests, clippy in the checkout's own `target/` (never a second
  `CARGO_TARGET_DIR`), one targeted failure or mutant check per new test, and
  the affected `scripts/diff-vs-main` scenarios with `DIFF_VS_MAIN_BIN_CACHE`.
- A new or changed test fails without the change: revert or mutate the fix
  and show the failing run (once per new test; do not repeat multi-mutant
  rebuild loops on fix rounds).
- Tests grow only with behaviour. Add a case to an existing test, table or
  fixture before writing a new test function. Test a behaviour once, at the
  lowest layer that proves it; a higher layer adds a case only for what the
  lower one cannot see. Delete the tests the change makes redundant, and give
  the net change in test lines.
- A change to a read or commit path reads no more than main: compare the
  object-store requests or reads per operation against main (the storage
  budget tests, or a counted run).
- A change to a commit, lease, rights, sync or read path gives the same
  results and makes no more storage requests than main: run
  `scripts/diff-vs-main` and show its output, with no differences or with each
  one declared in the scenario's `expect`. Add a scenario to
  `scripts/diff-vs-main.d/` when none covers the path. Its `state.*` is read by
  main's binary, so a reader change needs an `http` step or `bin = "reader"`.
- Code that splits, matches or highlights text handles non-ASCII input and
  window or token boundaries: run it on such inputs.
- Diff-first review: when CI is green and the PR body includes the required
  `scripts/diff-vs-main` output, review from the diff first and rebuild locally
  only to reproduce a concrete defect or when CI has not run. Once production
  code passes review, do not start further full review rounds over test or
  documentation nits.

## Issues

An issue is ready for an agent when it says what is wrong (with a number
where one exists), where in the code, when it is done (a checkable result),
and how to verify it (the `scripts/ci` row or test). General rules stay in
this file and CONTRIBUTING.md, not in issues.

## Safety

- Use `scripts/cargo` for local builds, tests, checks and clippy. It puts
  rustup's Cargo first on `PATH` and runs Forge under `mbx reserve`. Use this
  checkout's own `target/` and avoid mixing in plain Cargo builds.
- Builds and test cases of every checkout share the mbx scheduler, and it
  divides the cores. Do not throttle `scripts/ci` with `--jobs`, `taskset`,
  `nice` or `CARGO_BUILD_JOBS` to make room for another checkout. Keep the
  same Forge cache (default `~/.cache/fyrr-forge`) and mbx store
  (`MBX_CACHE_DIR`) across commands. Keep `MBX_CACHE_LINKS=0` (default in
  `scripts/lib.sh` and `scripts/ci-cases`) so ~500 MiB test executables do not
  evict shared dependency rlibs, and configure a fast linker (`mold` or `lld`)
  in `mbx` where available.
- Start and stop the fixtures only with `scripts/s3-fixture` and
  `scripts/keycloak-fixture`; build images only with `scripts/images`.
- Never prune Docker or touch containers, images or data you did not create.
