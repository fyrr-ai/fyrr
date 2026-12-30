# Contributing

Thank you for helping. This guide covers the build host, the one
verification command and the rules every change follows. Ask questions in
[Discussions](https://github.com/fyrr-ai/fyrr/discussions/categories/q-a).
Security issues go through [SECURITY.md](SECURITY.md), not public issues.

## A first change

Try the [Markdown provider](examples/markdown-provider) without building fyrr.
Install [uv](https://docs.astral.sh/uv/getting-started/installation/).
Run these commands from the repository root.

```sh
cd examples/markdown-provider
uv sync --locked
uv run --locked pytest tests/test_provider.py::test_content_matches_the_golden_output
```

In a clean Ubuntu 26.04 x86-64 container with uv 0.13.7, changing directories
took under 1 ms. Installing the pinned Python and dependencies took 24.36 s
with an empty cache. The test took 0.99 s and printed `1 passed`.

After an edit, repeat only the last command (0.26 s here). To select another
test, give pytest its file path and function name separated by `::`.
The [connector guide](docs/connectors/authoring.md) walks through this test.

Then take a [good first issue](https://github.com/fyrr-ai/fyrr/labels/good%20first%20issue).
Each names the files, the expected result and the command that checks it. None
needs a paid account. A change to a bundled connector needs only uv. For
changes to fyrr itself, start with the build host below.

## Build host

Builds are supported on **Linux x86-64 and aarch64**: the pinned tools
(`scripts/pins.env`) are Linux binaries for those two architectures and the
scripts use Bash and GNU utilities. `scripts/ci` runs on x86-64; aarch64 is
built and its images are checked by the release job. The [Apple silicon
wheel](#releasing) builds separately on macOS.

Install git, curl, openssl, Python 3.11 or newer, Docker with the compose
plugin, rustup, uv, mise, binutils (`readelf`), jq and a C compiler (GCC 12+
or Clang 6+). Allow about 10 GiB for `target/`.

```sh
mise install             # mr-boxington (mbx), pinned in mise.toml
scripts/doctor           # all checks, including Docker
scripts/doctor --local   # local development without Docker
```

If mise is inactive in your shell, prefix these scripts with `mise exec --`,
for example `mise exec -- scripts/doctor --local`. You can rerun
`scripts/doctor` safely. It checks Rust 1.100.1 (`rust-toolchain.toml`),
rustfmt, clippy and mbx. It prepares checksum-verified cargo-deny in
`target/tools`, uv-managed Python and the locked `connectors/.venv`.
Default mode also prepares the S3 fixture image. Local mode warns if mbx
is missing. The build helpers require it.

## Building

```sh
scripts/cargo build --locked -p fyrr                          # full build
scripts/cargo build --locked -p fyrr --no-default-features    # reader-only build
```

Use `scripts/cargo` for local builds, tests, checks and clippy. With mise
inactive, run `mise exec -- scripts/cargo build --locked -p fyrr`. The first
local build downloads [Forge v0.2.3](https://github.com/0xtlt/forge/releases/tag/v0.2.3)
into `target/tools/forge` and verifies the checksum from `scripts/pins.env`.
Keep the Forge pin and its compiler backend in sync with `rust-toolchain.toml`.
A standalone `cargo build --locked -p fyrr` works without Forge or mbx.
Switching between build tools can rebuild dependencies.

Forge shares compiled artifacts across worktrees under `~/.cache/fyrr-forge`
by default. To limit this store to 40 GB, run
`FORGE_HOME=~/.cache/fyrr-forge target/tools/forge/bin/forge store config set --max-size 40G`
after the first build.

Both variants write `target/debug/fyrr` in this checkout, so copy the first
binary before building the second if you need both. Neither links Python.

To run the bundled providers from a development build, point the writer at
the venv: `VIRTUAL_ENV=$PWD/connectors/.venv target/debug/fyrr writer
providers` (the full tests set it themselves). The Python SDK has its own
tests: `cd connectors && uv sync --locked --all-extras && uv run pytest`. It
supports Python 3.11 or newer (tested on 3.11, 3.12, 3.13 and 3.14); to try
another interpreter without touching `connectors/.venv`, give `uv` its own
environment, for example
`UV_PROJECT_ENVIRONMENT=/tmp/venv311 uv run --python 3.11 --all-extras pytest`.

`cd connectors && uv run --locked --all-extras mypy` checks the SDK, bundled
providers and example provider. Bodies are checked with partial signature
annotations; PyArrow's untyped API remains covered by Arrow contract tests.

## Layout

| Path | Content |
| --- | --- |
| `crates/fyrr-core` | Contracts, configuration, MCP tool schemas. No S3 or Lance. |
| `crates/fyrr-test-support` | Seeded inputs and deterministic simulations. Only test targets depend on this crate. |
| `crates/fyrr-storage` | The storage layer both halves use: object stores (S3, the local store), control objects, Lance dataset opening, hashing. Its write half (puts, compare-and-swap, deletes, fsync) compiles only with feature `writer-support`, which only `fyrr-writer` enables. |
| `crates/fyrr-reader` | Pinned Lance reads, authorization, hybrid search, read-through mirror, MCP over stdio and HTTP. |
| `crates/fyrr-writer` | Full build only: provider discovery, workers and their Python provider host, batch validation, committer, maintenance, directory and SCIM. |
| `crates/fyrr` | The `fyrr` binary; feature `writer` (default) is the full build. |
| `connectors/` | Python package `fyrr-connectors`: provider API, test kit and the bundled providers. |
| `packaging/pypi/` | Builds the platform wheel for `uvx fyrr mcp FOLDER` (needs v0.3.0). |
| `clients/python/` | Python package `fyrr-client`: synchronous and asynchronous clients of the HTTP API, with types generated from `schemas/openapi.json`. Separate from the binary. |
| `clients/typescript/` | npm package `fyrr-client`: a client of the HTTP API for server runtimes, with types generated from `schemas/openapi.json`. Separate from the binary; tested by the `typescript-client` workflow, not by `scripts/ci`. |
| `examples/` | The quickstart (configuration, documents and `run`), an independently built provider wheel and a derived-image Dockerfile. |
| `schemas/`, `fixtures/` | Generated JSON Schemas, golden contract documents and MCP goldens. |
| `plugins/`, `.claude-plugin/` | The optional Claude Code plugin and its marketplace manifest. Raise `version` in `plugins/fyrr/.claude-plugin/plugin.json` with every change; clients cache a plugin by version. |
| `docker/` | `Dockerfile` (targets `fyrr-reader` and `fyrr`), entry point, `compose.yaml`. |
| `deploy/helm/fyrr` | Helm chart: readers and one writer. Rendered and linted by `scripts/check-chart`. |
| `fuzz/` | Coverage-guided fuzz targets of the parsers of untrusted input; built only with `cargo +nightly fuzz`, outside the workspace and `scripts/ci` ([fuzz/README.md](fuzz/README.md)). |
| `deny.toml` | License and advisory policy. |

The storage layer lives in `fyrr-storage` so that `fyrr-reader` holds only what
the reader runs. The layer is a leaf: the reader passes its mirror in as a
store wrapper, and the mirror takes its tags and private directories from the
layer. The reader's head and artifact caches (`head_cache.rs`) stay in
`fyrr-reader`; the writer reads artifacts through them too. The writer still
uses the reader's embedding client, index list and index check, filter
compiler and metrics, so a change of `fyrr-reader` still rebuilds the writer.

## Verifying

```sh
scripts/ci --quick      # before a PR: core gates and local security scenarios
scripts/ci              # full suite: storage, connectors or maintenance changes
scripts/ci --images     # full suite plus image checks (compiles release binaries)
scripts/ci --jobs=2     # bound concurrent Rust cases (default: CPU/memory based)
scripts/ci --step=configuration "--step=schema drift" # exact names; others n/e
scripts/ci --step="reference docs" # standalone reference-doc verification
scripts/check-docs --render        # rewrite the generated docs: API routes, README index
scripts/ci --step="formal verification" # bounded protocol checks only
```

The separate [Live connectors](.github/workflows/live-connectors.yml) workflow
runs daily at 01:17 UTC or by manual dispatch on `main`. Restrict the
`live-connectors` environment to that branch. Only the test step receives
the listed test secrets. Never use production accounts. Bitbucket, Box,
Confluence, Jira, Salesforce and ServiceNow exchange client credentials for a new
access token on each run. Replace expiring static credentials in the environment
before they expire.

To repeat the check locally, build with `scripts/cargo build --locked -p fyrr`
after `scripts/doctor --local`, then run
`connectors/.venv/bin/python scripts/live-connectors --local`. The private
`~/.config/fyrr/live-scopes.json` file has the same shape as
`FYRR_TEST_CONNECTOR_LIVE_SCOPES`, a single-line JSON object keyed by provider with
`settings` and `scope` objects and no credentials. Keep each credential
in a mode 0600 file under `~/.config/fyrr/connectors/<provider>/<key>`.
For example, `linear/api_key` supplies `FYRR_TEST_CONNECTOR_LINEAR_API_KEY`.
Use `zulip-cloud` for the hosted Zulip credentials.
For YouTrack Cloud, use a permanent YouTrack token
in `youtrack/token` and set the service origin in `settings.api_endpoint`.
For Google Drive, put a service account's JSON key on one line in
`google-drive/token` and share a single Google Doc with that account as a
viewer. A service account cannot own the document, because it has no storage.

Each authenticated source also needs an `expected` object alongside
`settings` and `scope`. Set `root_id` to a stable test document and `query`
to words that retrieve it. Retain one private test record on each test board
or channel. The workflow never edits indexed content. A missing record,
empty source or failed check fails the job and emits a GitHub Actions error.
Changing public feeds are reported as observations. The run summary checks
each configured probe against the live catalog and fails on missing results.
Keep the scopes secret on one line so secret masking does not suppress JSON
job outputs that share a single line of punctuation with the secret.

The CLI builds a temporary index and searches as both an allowed and an
excluded reader. Fixed grants exercise local filtering.

Connectors listed in `SYNCED` have a module in `scripts/live_accounts`. It
removes one reader's access at the provider and restores it on exit. The
indexed content stays the same. Add `--only <provider>` to repeat one check.

- **Asana** removes and adds the reader's team on a private project. The free
  plan cannot share a project with a single person. The entry also needs a
  `reader` object with that `team_gid`. The reader belongs to the team and not
  directly to the project. Keep custom fields and start dates out of the
  project, because the free plan locks projects with paid features.
- **Bitbucket** deletes and sets a second workspace member's permission on the
  private repository. The member needs no other access to it. The index reads
  with a workspace OAuth client that uses the client credentials grant and the
  pull request read scope. Bitbucket changes permissions only with the API token
  of an administrator. Atlassian ends such tokens after at most a year. Replace
  `bitbucket/admin_token` and `bitbucket/reader_token` before 21 December 2027.
- **Box** deletes and creates an app user's collaboration on the test folder.
  The entry also needs the `enterprise_id` and a `reader` object with the app
  user's `user_id`. The app uses the Client Credentials Grant and may generate
  user access tokens.
- **ClickUp** keeps the List private and changes only the reader's entry in
  its access list.
- **Coda** deletes and adds a read-only permission on the test document for
  the person who owns `reader_token`. That person needs a separate account
  and no access through a folder, link or workspace. Create `sharing_token`
  without any scope, because Coda refuses sharing calls from a scoped token.
  `token` only reads the document.
- **Confluence** removes a second service account from the group in
  `reader_group_id` and adds it back. That group is the only one allowed on the
  test page. Both organization service accounts sign in with OAuth 2.0 client
  credentials. Allow the sync account on the page too, and give it the Confluence
  roles App admin and User access admin. To test footer comments, give its OAuth
  client the additional scope `read:comment:confluence` and keep a footer comment
  on the test page. Then set `scope.comments` to `true` and `expected.query` to
  a unique word in that comment. To check attachments, grant the sync client
  `read:attachment:confluence`, set `scope.include_attachments` to `true` and
  attach a PDF containing the query to the page named by `expected.root_id`.
  Use the same word in the comment and PDF when testing both.
- **Discord** deletes and sets the permission overwrite of a second member on a
  private channel. That member has no roles and does not own the server. A bot
  cannot read as a member, so the check compares the roles and overwrites from
  which Discord derives access. The bot needs Manage Permissions in the channel.
- **Dropbox** removes and adds a second account as a viewer of a shared folder and
  adds the folder to that account's own Dropbox again. Both accounts are free and
  sign in to one development app. `refresh_token` has only the two read
  permissions. `sharing_refresh_token` and `reader_refresh_token` also need
  `sharing.write`, and the reader's needs `account_info.read`. Dropbox shares
  only with a verified e-mail address. The refresh tokens do not expire.
- **GitHub** removes and adds a second person as a collaborator on a private
  repository. Use a separate organization whose base permission is
  `No permission`, and let that person join it once. Install a private app with
  write access to Administration and read access to Contents, Issues, Pull
  requests and Metadata. Its key in `github/private_key` does not expire. The
  entry also needs the person's numeric `reader_id`. The check has no token for
  them and compares the effective permission that GitHub reports.
- **Google Calendar** deletes and adds the sharing rule of a second service
  account. The first service account creates and owns the calendar, so the check
  needs only a Google Cloud project with the Calendar API and no billing. Share
  the calendar with nobody else. Store both JSON keys on one line. They do not
  expire.
- **Jira** hands the project lead from the person in `reader_account_id` to the
  sync account and back. Nobody else may browse the project. The reader must be a
  person, because the connector grants nothing to service accounts, so the check
  asks Jira for that person's effective permission. It also syncs members and
  links the person in a local directory snapshot. The sync account signs in like
  the one for Confluence. To check attachments, keep `expected.root_id` set
  to the issue, set `scope.include_attachments` to `true` and use a word found
  only in an attached file for `expected.query`.
- **Salesforce** deletes and creates the share of one private record for a
  read-only user. The entry also needs a `reader` object with that user's
  `user_id` and `username`. The user signs in with the OAuth JWT bearer flow.
  Replace `salesforce/reader_private_key` and the certificate of the Fyrr
  Reader app before the certificate expires in December 2036.
- **HubSpot** clears and sets the owner of one company in a developer test
  account. The reader sees only companies they own. The owner is not indexed, so
  the revision stays the same. Keep automatic rotation of `hubspot/service_key`
  off. `hubspot/refresh_token` comes from a user-level app and stays valid while
  the reader keeps the app installed. The test account expires after 90 days
  without API calls.
- **Linear** creates a temporary comment on the test issue and deletes it after
  the search check. It suspends and reactivates a second member of the test
  workspace because private teams need a paid plan. The entry also needs that member's
  user ID as `reader_id`. `linear/reader_api_key` is their personal API key.
  Never use an account that belongs to a person.
- **monday.com** removes and adds a second member's subscription to a private
  board. Use a free developer account, because other free accounts have no
  private boards. Both credentials are personal API tokens.
- **Notion** moves one page between a parent that the reader can open and one
  it cannot. The entry also needs a `parents` object with their page IDs as
  `shared` and `private`. `notion/writer_token` belongs to an internal
  connection that can edit both. `notion/reader_token` is an OAuth token
  limited to the shared parent, because the only member of the test workspace
  cannot give up access. Never use such a token for a real reader.
- **Trello** removes a second account from a private board and adds it back.
  `trello/token` is the board owner's read-only token and `trello/admin_token`
  the owner's write token, both for the app in `trello/api_key`. The second
  account grants read access to another app, whose key is
  `trello/reader_api_key`. Store that token in `trello/reader_token`.

Run `connectors/.venv/bin/python scripts/live-connectors --isolated` as an
unprivileged Linux user with Docker and OpenSSL. This step uses no hosted
credentials. For synced readers it creates private data, revokes access, runs
only a permissions sync and commit, then verifies that restoring access
returns the document. For fixed readers, `--isolated gitea-forgejo` checks
that a reader finds both an issue comment and a Markdown file in a private
repository and an outsider finds neither. `--isolated mattermost` does
the same for a thread reply and a standalone post in two public channels.
`--isolated paperless-ngx` uploads a text file and checks who can find its
contents after ingestion. These checks cover local filtering only.
The PostgreSQL test uses TLS and row-level security. Nextcloud changes
a folder share and Samba changes folder permissions. The S3 test needs
`curl` with SigV4 support and uses the repository's RustFS fixture. It
replaces the policy of a second RustFS user to deny and restore object reads
without changing the object. Its result only covers S3 compatibility, not
AWS IAM, and does not count as verified revocation.
The knowledge tests change a BookStack role's access to a page, anonymous
read access on MediaWiki and membership of an Outline collection.
Temporary files, containers, networks and volumes are removed on exit.
Providers without a free account that can prove revocation have a stand-in in
`scripts/live_simulated`. It serves synthetic data on a loopback port with the
answers that the provider documents, and it takes alice's access away and gives
it back. `--isolated simulated` runs the same steps against all of
them, and `--isolated simulated --only onedrive` against one. The result
`SIMULATED` proves what Fyrr does with these answers, not how the provider
behaves, and never counts as verified. A new stand-in is one module there.
Prefer a server of the connector tests or a public emulator over new code.

To check a stand-in against a published API description, follow
[`test_miro.py`](connectors/tests/test_miro.py). Check the licence first.
If it forbids copying, explain that in the pull request and stop. Otherwise
keep only the response schemas you use, their exact URL, the fetch date and
the licence in `connectors/tests/specs/<provider>/`. Validate both stand-ins
offline. Run the connector with each optional field omitted and each nullable
field set to `null`, one at a time. Check the indexed text, safe default or
quarantine. Explain any scan failure in the test. Missing evidence of access
must grant nobody access. The result stays `SIMULATED` because the test never
contacts the service.

Run one group with `--isolated storage`, `--isolated knowledge`,
`--isolated gitlab`, `--isolated discourse` or `--isolated zulip`. GitLab CE removes and
restores a Reporter on a private project. Discourse moves a topic between
General and Staff and checks the anonymous HTTP response after each move.
The GitLab and Discourse images each need about 5 GB after extraction.
Zulip removes and restores a subscriber in a private channel with shared
history and checks the membership list after each change. The separate
Zulip Cloud probe uses fixed readers and never changes subscriptions.
Actions gives each group a separate runner with a copy of the same CLI.
Once the build succeeds, up to three groups run alongside the external
account checks. Only the external job uses the test environment.

YouTrack Server runs separately with the default license. Its
[unattended installation](https://www.jetbrains.com/help/youtrack/server/youtrack-docker-installation.html)
accepts the JetBrains agreements. Read the
[subscription terms](https://www.jetbrains.com/legal/docs/youtrack/subscription/),
[license](https://www.jetbrains.com/legal/docs/youtrack/license/) and
[privacy notice](https://www.jetbrains.com/legal/docs/privacy/privacy/).
Only if you accept them, run
`FYRR_ACCEPT_YOUTRACK_TERMS=1 connectors/.venv/bin/python scripts/live-connectors --isolated youtrack`.
The local suite skips this server without consent. Fyrr's main workflow
enables it for temporary tests. The test removes and restores a project
team member while keeping the issue revision unchanged. It checks the
reader's access through YouTrack and the CLI. The separate YouTrack Cloud
check uses fixed readers.

Jira and Confluence Data Center run separately too, each with PostgreSQL and Atlassian's
[three-hour test license for app developers](https://developer.atlassian.com/platform/marketplace/timebomb-licenses-for-testing-server-apps/).
The test reads the key from that page on each run and never stores it.
Downloading or starting a server accepts the
[customer agreement](https://www.atlassian.com/legal/atlassian-customer-agreement)
and [product terms](https://www.atlassian.com/legal/product-terms). Read the
[developer terms](https://developer.atlassian.com/platform/marketplace/atlassian-developer-terms/)
too. Only if you accept them, run
`FYRR_ACCEPT_ATLASSIAN_DC_TERMS=1 connectors/.venv/bin/python scripts/live-connectors --isolated jira-dc`
and the same with `confluence-dc`. The local suite skips both servers without
consent. The tests take away and give back a reader's permission on a private
Confluence space and their membership in the Jira project role that grants
Browse Projects. The page or issue revision stays the same, and the test checks
each step with the reader's own token.

The workflow summary lists every connector from the package entry points.
The count requires a successful CLI search, outsider denial, revocation
and restoration against an isolated service or a managed test account.
Fixed-reader checks with permanent or automatically renewed credentials
are reported separately. Other probes remain provisional.
Only connector names and result codes pass from the tests to the report.
A retry that fails during setup reports missing results for that group.
The CLI artifact expires after one day. After expiry, rerun all jobs to
rebuild the CLI or start a fresh run on `main`.

The [TLA+ models](formal/README.md) cover publication, recovery of content
and receipt-only batches, revocation, namespace deletion and copying, and
sync replay. Both tiers run `scripts/check-formal`.
It downloads the pinned native Everystate executable on first use.
The Rust case workers separately check the traces named in `scripts/ci-cases.json`
against the same models. Update the model and its Rust observations together
when changing a protocol.

`scripts/ci` runs doctor, rustfmt, clippy for the workspace and the
reader-only build, the test-case ownership guard, unit, contract,
configuration and schema tests in the full build, CLI and privacy tests in
both builds, the debug
reader-only link check, `cargo deny`, the Helm chart check, the Python SDK, the Python client and the example
provider, the quickstart on local storage, local-storage scenarios,
and a small external-services set against owned RustFS and Keycloak fixtures.
It keeps going after a failure and writes
`target/ci-logs/<UTC stamp>/` with one log per step and `summary.txt`.
Set `FYRR_CI_LOG_DIR` to choose a different directory. Relative paths are
resolved from the checkout root.

Local builds, including `scripts/ci`, run Forge under `mbx reserve` with
rustup's Cargo first on `PATH`. Each build reserves up to eight cores by
default. Set `FORGE_JOBS` to change this or pass a positive `-j` to
`scripts/cargo` for one build.

On GitHub Actions, the shared test build, compiler checks, mutation jobs
and TypeScript client's Rust build use Forge. The mbx action caches Cargo's
`target/` for the pinned Rust and Forge versions. Only the CI build on
`main` refreshes this cache after removing workspace artifacts. Standalone
CI, including verification before a release, and release builds use mbx
with LLVM and a separate cache.

Each test feature set is built once. Cases execute preserved
full and reader-only artifacts in a bounded pool. Set `--jobs=N` or
`FYRR_CI_JOBS=N` to bound concurrency. Every case also reserves two cores
from the mbx scheduler, which the builds of every checkout on the machine
share, so concurrent runs in several worktrees wait for cores instead of
slowing each other's cases past their deadlines. Do not lower `--jobs` to
make room for another checkout.

The pool reports slow workers every minute in the job log and `ci.log`,
including up to three pending cases and the path to the worker log.
Each worker has 10 minutes in the quick tier or 30 minutes in the full
tier, including its wait for cores. On timeout the pool stops that worker's
process group, fails its whole batch and continues with the other workers.

Each case owns its fixtures; failed
fixtures and all logs remain for diagnosis (`FYRR_CI_KEEP_FIXTURES=1` also
keeps successful fixtures). A case that cuts storage at every write
position and makes a fixture for each runs two positions at a time, each
with a test clock of its own; `FYRR_TEST_SWEEP_JOBS=N` sets how many, up to
the host's cores. When `/dev/shm` is a writable tmpfs, fixtures
are in `/dev/shm/fyrr-<hash of the checkout>` (`FYRR_TEST_TMP`); the next
top-level run removes them when no process of the checkout uses them, and a
reboot always. Never share a
writable `CARGO_TARGET_DIR` or run two top-level CI processes in one
checkout. Compiler actions can be shared across worktrees; their Cargo
outputs stay private. The mbx store is kept under 40 GiB (`MBX_GC_MAX_SIZE`),
and linked executables are excluded (`MBX_CACHE_LINKS=0`) so ~500 MiB test
binaries do not evict shared dependency rlibs.

`scripts/ci-cases.json` owns the cases and their `quick`/`full` tiers; the
ownership gate checks all cases, including those excluded from the selected tier.
A row owns the cases under its prefixes (`owns`). A prefix ends at a test group
(`full:fyrr:test:integration/dense_path::`) or a module (`full:fyrr:test:integration/dense_path::incremental::`)
and carries a tier and `seconds`, the mean time of one case; the pool only uses
it to start long cases first. The longest prefix wins, and an exact entry in
`cases` beats any prefix. `children` names the tests that a parent case runs
in a child process. A row marked `batch` needs no fixture: one worker runs
its cases in one test process per test binary, with `TMPDIR` set to
`FYRR_TEST_TMP`. Every Rust row takes each case's result from the file
libtest's `--logfile` writes, never from test output. A case passes only when
that file says so and its binary's run had no harness error (launch, fixture
cleanup) and no nonzero exit that a failed case does not explain.

Run `scripts/ci --quick` before a PR. It runs all core gates, CLI and privacy
cases, the Python SDK and example, local quickstart, and the local scenarios
for permission filtering, revocation, fail-closed authorization and CAS/leases.
Its `doctor --local` preflight does not require Docker or fetch service images.
The full `scripts/ci` is required when changing storage, connectors or
maintenance; it adds the remaining local scenarios, providers, real S3,
Keycloak and long maintenance/history campaigns. Cases excluded by the tier
are `n/e` in `case-plan.json` and row results; wholly excluded rows are `n/e`
in `summary.txt`. A mixed row counts only its selected cases as passed.

The merge queue selects tests against the current tip of main. For the first
entry it can reuse a successful first PR run from the past 24 hours. The
tested merge must have the same tree and parents matching main and the PR
head. `scripts/ci-queue-reuse` checks the recorded merge SHA and every
expected job, including each shard. Both required aggregate checks still run
and report the source run ID. Changes to workflows, local actions or the reuse script,
missing evidence and API errors all trigger normal queue testing.

Every PR starts the `select` job of
`.github/workflows/ci.yml`, which reads the whole diff of the PR in seconds:
it skips the quick job when only docs, the site, Markdown or issue templates
change (not the quickstart or the guides), as main's `push` filter does, and
names the full-tier rows the `rows` job runs beside the quick job, each row on
its own runner. `scripts/ci-rows-for-paths` maps reader and `fyrr-storage`
sources to `local: retrieval-publication` and `local: tools`, the reader's
authentication, HTTP and serving code also to `local: identity`, its probe
walk and dense lane (`routing.rs`, `search/dense.rs`) also to
`local: identity` and `local: maintenance`, its mirror,
scheduler, preparation, serving-head cache and shared futures (`shared.rs`) also
to the reader's `local storage` rows
(`reader requests`, `reader version checks`, `reader prewarm and API keys`),
`fyrr-storage`'s `lib.rs` and `local.rs` to these and the writer's `local storage`
rows (`idle writer`, `writer service`, `writer`), writer
maintenance to `local: maintenance`, writer apply/listing code to
`local: incremental`, and the writer service, its idle tick and lease peek,
group commit, namespace copy and delete, preparation and the prepared source to
the writer's `local storage` rows, and to the reader's rows whose cases run that
code too: all three for `writer commit`, group commit, its lease, namespace
create and delete, publication and syncing a source; `reader requests` for
the writer service, its write API, direct commit and schema checks. Namespace copy selects only the writer's rows. The
Keycloak directory pull selects `external: keycloak`. A connector that has a row
(`local: github`, `local: google-drive`, `local: jira`, `local: notion`,
`local: slack`) selects it. The test
modules `scripts/ci-cases.json` gives each of
those rows select that row, and the harness they share
(`crates/fyrr/tests/dense_path.rs` and `dense_path/harness/`, where every helper
that more than one module uses lives) selects every row that runs cases from them.
A change to `.github/workflows/ci.yml`, `.github/actions/setup-forge/action.yml`
or `scripts/ci-shards.json` selects every row the map names.
One `build` job supplies the prebuilt test executables to `quick-client`, four
Rust shards and every leg of `rows` (`FYRR_CI_PREBUILT=1`). Main always builds
them. PRs and merge groups can reuse the archive for identical build inputs.
Add any new compile-time files outside `crates/` to `scripts/ci-rows-build`.
The quick shards leave the quick cases of each row a leg runs whole to that leg
(`scripts/ci --skip-step=NAME`): the required `full-tier rows for changed
paths` passes only when the leg passed. A path the map does not name selects nothing, and a
PR that selects no row starts no `rows` job. A newer revision of the PR cancels it with the other
jobs. Each row's wall time is a notice on the PR's checks, and the check
`full-tier rows for changed paths` passes when every selected row passed or
none was selected. When a row takes
longer than the quick tier, split it in `scripts/ci-cases.json`, or shard it.

`scripts/ci-shards.json` shards a long row (`local: incremental`,
`local: maintenance`, `local: identity`): it gives each case of the row a shard
`k` of `n` and the case's measured seconds. Shard `k` is a row of its own,
`<row>-<k>` titled `<title> k/n`, with its own step, runner and
`cases.json`; it starts its longest cases first. The row's own title selects
all its shards, in `scripts/ci-rows-for-paths` and in `scripts/ci --step`.
`scripts/ci-cases check` fails while a case of a sharded row is in no shard,
when the table names a case the row does not own, and unless the shards
together run every case exactly once. Rebalance a row from the `cases.json`
files of a recent run, which take the mean when a case has several:

```sh
gh run download RUN_ID -R fyrr-ai/fyrr -p 'ci-rows-logs-*' -D /tmp/rows
scripts/ci-cases shard local-incremental 4 /tmp/rows/*/*/*/cases.json
```

Each case goes, longest first, to the shard with the fewest seconds so far.
A case without a measurement keeps the table's seconds, else its prefix's.
`scripts/ci-cases shard ROW 1` removes the row's shards.

Changes confined to `examples/quickstart/` run the local quickstart row when
successful CI has cached a binary for their exact base commit on main. A cache
miss runs the usual quick tier. The `v*` tags run the full tier and then build the release
artifacts and images in a separate job (see
[Releasing](#releasing)).
New PR commits cancel superseded CI runs. On main, the active run finishes
and the newest pending revision runs next.
Private repositories use `--debug-only` and skip release artifacts.

This checkout owns its `target/`. Fat-LTO and image checks run only with
`--images` and in `scripts/release`; quick and full CI check the debug
reader-only binary's Python independence and report release-only rows as
`n/e`.

Read `summary.txt` the way CI does:

- a test step that selected zero tests **fails**;
- a check that did not run is `n/e` (not evaluated), never passed;
  release-only rows are `n/e`;
- report the per-step passed, failed and ignored counts with your change.

Changes to `docker/`, the SDK's packaging, provider install paths or
anything that moves image size also need `scripts/ci --images`.

| Script | What it does |
| --- | --- |
| `scripts/ci-cases check\|inventory\|run ROW` | Test-case ownership; runs one CI row exactly as CI does. |
| `scripts/ci-cases shard ROW N [cases.json ...]` | Writes `scripts/ci-shards.json`: the row's cases in `N` shards balanced by measured seconds. |
| `scripts/s3-fixture start\|env\|status\|stop` | A loopback RustFS container for this checkout; `env` prints the `FYRR_TEST_S3_*` variables. |
| `scripts/keycloak-fixture start\|env\|status\|stop` | A loopback Keycloak for the identity rows. |
| `scripts/check-reader-only` | Proves the reader-only build contains no writer or provider code, and that neither build links Python. |
| `scripts/check-chart` | Lints and renders the Helm chart and checks its versions. Needs no image, Docker or cluster; `scripts/images` runs it too. |
| `scripts/bench-write [--storage local\|fixture\|s3]` | Measures write latency and write-to-searchable time of the real HTTP path: p50, p90 and p99 per batch size, object-store operations per write, and the fragment and index-segment counts. Results go in [docs/investigations/write-latency.md](docs/investigations/write-latency.md). |
| `scripts/eval-retrieval` | Checks [judged passages and held-out vector recall](docs/investigations/retrieval-evaluation.md) over HTTP with two reader keys on local storage. |
| `scripts/bench-keyword-hybrid` | Compares [keyword and hybrid search](docs/local-cache.md#when-to-add-a-model) with the local cache model and Czech and English queries. |
| `scripts/bench-filtered-recall` | Measures the recall@10 of filtered vector search on the real HTTP path, for filters that keep 50%, 10%, 1% and 0.1% of the rows with values spread evenly and clustered by partition, against the exact scan. Results go in [docs/performance.md](docs/performance.md#dense-search-under-a-request-filter). |
| `scripts/bench-fts-positions` | Builds the full-text index of the same corpus without and with token positions on the real writer and measures the growth in bytes. Results go in [docs/tuning.md](docs/tuning.md#the-size-of-the-positions). |
| `scripts/images` | Builds, tests and measures both images. It compiles the binaries in the pinned builder stage, or packages existing ones with `--binaries DIR`. |
| `scripts/release` | Assembles versioned local release artifacts with SHA-256 sums; it publishes nothing itself (see [Releasing](#releasing)). |

`scripts/images` retains superseded image IDs. Reclaim their storage manually
only after confirming that no tag, digest or container still needs them.

Fuzz the parsers of untrusted input (configuration, filters, provider-host frames
and Arrow IPC, connector contracts, write and read request bodies) with
`cargo +nightly fuzz`; [fuzz/README.md](fuzz/README.md) says how. A defect a
fuzzer finds gets a regression test in the normal suite.

Run an individual scenario through the same entry point:

```sh
scripts/ci "--step=local: tools"
scripts/ci "--step=real S3: object-store"
```

Local rows need no Docker fixture. `scripts/ci` supplies their development
secrets and child executable paths. `FYRR_TEST_BACKEND` selects local or S3
for shared scenario bodies; the committed ownership map selects it in CI.

The fixture scripts touch only the containers they labelled for this
checkout. Never prune Docker or remove containers, images or volumes you did
not create.

## Rules for changes

- **Tests.** Every executable test case has exactly one owner row in
  `scripts/ci-cases.json`. A new test under a prefix a row already owns needs
  no edit, unless `scripts/ci-shards.json` shards that row: then
  `scripts/ci-cases shard ROW N` gives it a shard. A new module needs a prefix in the row that runs it; a test that
  must run in another row or tier than its prefix gives it needs an exact entry
  in that row's `cases`. A new test in a mixed module takes the row and tier of
  the module's prefix, so check where it runs. `scripts/ci-cases check` fails
  on an unowned case, a stale entry, or an exact entry its prefix already covers.
  It also fails on a file in `crates/*/tests/` that the `integration.rs` beside
  it does not declare.
  It also fails on a code of `WriterError` or `ReaderError` that no test names
  and that `scripts/untested-error-codes.txt` does not list, and on a listed
  code that a test names now. Name a new code in the test that raises it; the
  list only shrinks.
- **Contracts.** `schemas/`, the SDK's schema copies and `fixtures/mcp/` are
  generated from the Rust types. Regenerate them with
  `FYRR_UPDATE_GOLDEN=1 scripts/cargo test --locked -p fyrr-core --test integration generated::`
  and review the diff. Compare each changed contract with its last released
  version. If all changes are additive (for example, new optional fields),
  use the next minor version; otherwise use the next major version, and
  published data is then republished, not migrated. A released 5.0 that
  became 5.1 for an additive change stays 5.1 for further additive changes
  and becomes 6.0 after a breaking one. Which contracts and interfaces are
  promised to users, and which stored formats stay internal, is in
  [compatibility](docs/upgrades.md#compatibility). The SDK's `versions.py`
  must match the contracts it ships. The configuration schema has its own
  `x-fyrr-schema-version`, currently `6.3`.
  `schemas/openapi.json`, the OpenAPI description of the HTTP API, is
  generated from the request and response types of the `/v1/` routes
  (`fyrr_core::http_api`, `fyrr_core::mcp`). A change of such a type also runs
  `scripts/ci "--step=schema drift"`; the Python client's types are generated
  from it, and `scripts/ci "--step=python client"` fails until you regenerate
  them (`cd clients/python && uv run python tools/generate_models.py`). The
  TypeScript client's types come from it too: the `typescript-client` workflow
  fails until you run `npm run generate` in `clients/typescript`.
- **Dependencies.** A new dependency needs a license and advisory verdict in
  `deny.toml`.
- **Secrets and privacy.** Secrets never enter the repository, configuration
  files or logs; configuration holds `{ env = "VAR" }` references. The
  privacy test (`crates/fyrr/tests/privacy.rs`) plants markers in secrets,
  document text, identities and queries, runs every CLI path and asserts that
  none appears in output or written files. A new CLI path, log or artifact
  joins that test.
- **Python.** No crate links Python. Providers run in a Python host process
  that a `fyrr writer __worker` process starts in its own process group
  (`python -S -c BOOTSTRAP`, built in `python/host.rs`) and talks to over a
  socket that is the host's stdin. The bootstrap uses only built-in modules to
  settle the descriptors (the socket moves to a close-on-exec descriptor and
  every other inherited descriptor is closed) before it runs site code and
  imports `fyrr_connectors.host`. The frames are bounded before they are read,
  Arrow streams are inspected before they are decoded, and every failure is a
  closed diagnostic. A change to the protocol bumps `PROTOCOL_VERSION` on both
  sides (`host.py` and `python/wire.rs`).
- **Reader-only build.** It contains no writer and no provider code;
  `scripts/check-reader-only` proves it.

## Code and commits

- Run `cargo fmt --all` and `scripts/cargo clippy … -- -D warnings` for both
  builds. Use `ruff check` and `ruff format` for Python.
- Code, comments, docs and commit messages are in English.
- Subjects follow `type(scope): summary` (`fix(writer): …`,
  `docs(connectors): …`), imperative, at most 72 characters. The body says
  what changed and why and, for behavior changes, which `summary.txt` rows
  verify it.
- One change per commit: a behavior fix and an unrelated refactor are
  separate commits.
- No chronology, machine names, local paths, credentials or ticket
  identifiers in code, docs or messages. Documentation describes current
  behavior.
- Do not commit `fyrr.toml`, `.env` files or build outputs.

## Releasing

`scripts/release` uploads nothing. Raise `version` and `appVersion` in
`deploy/helm/fyrr/Chart.yaml` with the workspace version (`scripts/check-chart`
fails when they differ). Pushing a `v*` tag that matches the
workspace version in `Cargo.toml` starts `.github/workflows/release.yml`: it
runs CI (`scripts/ci`, full tier) and, only if CI passes, runs
`scripts/release` on linux-x86_64, linux-aarch64 and macos-arm64. Each Linux
job links its fat-LTO binaries once and packages those same files in images
(`image_binaries release` in the platform's manifest). `scripts/release-combine` joins
the platforms: `manifest.txt` lists them, each platform's own manifest is
kept as `manifest-<platform>.txt`, and `SHA256SUMS` covers every file. The
workflow uploads that directory to a draft GitHub release, pushes each image
to GHCR per architecture and as one multi-arch manifest under the version,
and then publishes the release; reruns resume the draft or leave an
already published release unchanged. Release logs stay under
`target/release-logs/<version>/`, outside the downloadable artifacts. Image
archives retain checkout-owned tags, recorded as `image_tag` in the
platform's manifest. Bare binaries use the host ABI; their measured runtime
requirements are recorded in the same manifest (see
[downloadable binaries](docs/deployment.md#downloadable-binaries)).

With images, `scripts/release` writes two listings for the same full image.
After GHCR has both architectures, the tag workflow submits `server.json`
to the MCP Registry using GitHub OIDC. A registry failure leaves the release
intact. Rerunning the job skips an identical listing.
Use the release's `catalog.yaml` to test `search` and `fetch` in Docker Desktop.
It keeps one container running so indexing can finish between calls.
The submission file `server.yaml` pins the source commit.
[Docker's archived generator](https://github.com/docker/mcp-registry/blob/main/CONTRIBUTING.md)
drops `longLived`. Before submitting, confirm Docker's submission process
and check that the generated catalog sets `registry.fyrr.longLived` to `true`.

On Apple silicon, `scripts/release --macos-wheel DIR` builds only the full
CLI wheel in a fresh output directory. It sets `MACOSX_DEPLOYMENT_TARGET=12.0`
to match the arm64 wheel of the PyArrow version in the lockfile. It checks the Mach-O
minimum OS, system libraries and ad hoc signature before packaging
`macosx_12_0_arm64`. It runs a folder search and edit with uvx and the local
SDK wheel. The Mac build skips LTO to fit the hosted runner.

Each Linux platform packages its full binary in a `fyrr` wheel for glibc 2.34
or newer, including when you pass `--no-packages`. Each wheel takes its version
from the workspace and pins `fyrr-connectors` to the version in
`connectors/pyproject.toml`. To test before publication, use the combined
release directory for `DIR` and the wheel for your platform for `WHEEL`.
Run `uvx --find-links DIR --from WHEEL fyrr --version` online once to cache
PyArrow and its package index metadata. A locked `uv sync` can cache the
wheel without that metadata. Then use the same Python and uv cache for
`uvx --offline --find-links DIR --from WHEEL fyrr mcp FOLDER`.

The x86_64 job also builds the Python client and SDK (source archives and
wheels) and the TypeScript client (npm tarball). For a local build, use
the Node.js version in `clients/typescript/.node-version`. Pass
`--no-packages` to `scripts/release` on Linux aarch64.
Before tagging, check the [package versions](docs/upgrades.md#client-and-sdk-versions).
Bump the version of each changed package and update its lockfiles. For
the SDK, also update `connectors/src/fyrr_connectors/versions.py`.

Configure trusted publishing for `fyrr-ai/fyrr`, workflow `release.yml`,
on PyPI for `fyrr`, `fyrr-client` and `fyrr-connectors` and on npm for `fyrr-client`.
After GitHub publishes the release, each package job downloads the release
files, verifies their SHA-256 checksums and uses OIDC to publish them.
The connectors job publishes `fyrr-connectors` before the three `fyrr` wheels.
If an upload fails, rerun the failed job. It skips files with identical
contents. If the registry already has different bytes for that version,
cut a new release with a new package version.

The Linux build jobs need more memory than GitHub's free runners have: a fat-LTO
link peaks above 12 GB. They run on Blacksmith runners by default
(`blacksmith-16vcpu-ubuntu-2204` and `blacksmith-16vcpu-ubuntu-2204-arm`),
which requires the Blacksmith GitHub App on the repository. To use other
runners, set the repository variables `RELEASE_RUNNER_X86_64` and
`RELEASE_RUNNER_AARCH64` to labels for runners with at least 24 GB of memory.
Use Ubuntu 22.04 or a toolchain targeting glibc 2.34 or older. Running the
workflow by hand (`workflow_dispatch`) builds and joins the artifacts
without publishing anything. Without suitable runners, assemble the release
on a maintainer machine as described below.

The Linux jobs use GCC 12 and G++ 12 on Ubuntu 22.04. `scripts/release`
rejects either binary if it references a glibc symbol newer than 2.34.
On a newer host, use `scripts/release --binaries DIR` with `fyrr` and
`fyrr-reader` built from the same commit on a compatible system.
The manifest then records `binary_build supplied`.
After downloading the artifacts, verify and load the full image with:

```sh
sha256sum --check SHA256SUMS
image_tag="$(awk '$1 == "image_tag" {print $2}' manifest-linux-x86_64.txt)"
docker image load --input fyrr-image-0.2.1-linux-x86_64.tar.gz
docker run --rm "fyrr:$image_tag" --version
```

The reader archive uses the same tag under `fyrr-reader`.
When tagging, rename `[Unreleased]` in `CHANGELOG.md` to `[X.Y.Z] - YYYY-MM-DD`.
