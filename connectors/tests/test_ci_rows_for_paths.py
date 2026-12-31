"""The full-tier rows a pull request's changed paths select."""

import importlib.machinery
import importlib.util
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
READ = ["local: retrieval-publication", "local: tools"]
# The writer's and the reader's rows of `local storage`, each shorter than the
# quick tier.
WRITER = ["local storage: idle writer", "local storage: writer service", "local storage: writer"]
STORAGE_READER = [
    "local storage: reader requests",
    "local storage: reader version checks",
    "local storage: reader prewarm and API keys",
]
# The rows the harness of the test modules selects: each that runs their cases.
EVERY = [
    "local: retrieval-publication",
    "local: tools",
    "local: identity",
    *STORAGE_READER,
    "local: error-codes",
    *WRITER,
    "local: maintenance",
    "local: incremental",
    "external: keycloak",
    "local: publication-lifecycle",
    "local: github",
    "local: google-drive",
    "local: jira",
    "local: notion",
    "local: slack",
]
LIFECYCLE = ["local: publication-lifecycle"]
SCRIPT = ROOT / "scripts/ci-rows-for-paths"
loader = importlib.machinery.SourceFileLoader("ci_rows_for_paths", str(SCRIPT))
rows = importlib.util.module_from_spec(importlib.util.spec_from_loader("ci_rows_for_paths", loader))
loader.exec_module(rows)


@pytest.mark.parametrize(
    ("paths", "selected"),
    [
        (
            [
                "crates/fyrr-reader/src/generation.rs",
                "crates/fyrr-reader/src/search/authorization_cache_tests.rs",
                "docs/reader-writer.md",
            ],
            ["local: retrieval-publication", "local: tools"],
        ),
        (
            ["crates/fyrr-reader/src/http/mcp.rs"],
            ["local: retrieval-publication", "local: tools", "local: identity"],
        ),
        # The probe walk and the dense lane select the rows of the
        # restricted-caller and model-growth cases.
        (
            ["crates/fyrr-reader/src/routing.rs"],
            [*READ, "local: identity", "local: maintenance"],
        ),
        (
            ["crates/fyrr-reader/src/search/dense.rs"],
            [*READ, "local: identity", "local: maintenance"],
        ),
        # The reader's mirror, scheduler and preparation select only the
        # reader's `local storage` rows.
        (["crates/fyrr-reader/src/mirror.rs"], READ + STORAGE_READER),
        (
            ["crates/fyrr-reader/src/serve/scheduler.rs"],
            [*READ, "local: identity", *STORAGE_READER],
        ),
        (["crates/fyrr/tests/dense_path/storage_budget.rs"], STORAGE_READER + WRITER),
        # The documents a count scans: the write API's one-row documents and
        # the scan's requests.
        (
            ["crates/fyrr-reader/src/tools/filters.rs"],
            [*READ, "local: identity", "local storage: reader requests"],
        ),
        (
            ["crates/fyrr-reader/src/filter.rs"],
            [*READ, "local: identity", "local storage: reader requests"],
        ),
        (["crates/fyrr-reader/src/mirror/range.rs"], READ + STORAGE_READER),
        # A fetch and its cursor: the reader's `local storage` rows and the
        # identity row, which fetch with a cursor across keys and roles.
        (
            ["crates/fyrr-reader/src/tools/fetch.rs"],
            [*READ, "local: identity", *STORAGE_READER],
        ),
        (["crates/fyrr-reader/src/tools.rs"], [*READ, "local: identity", *STORAGE_READER]),
        (["crates/fyrr-reader/src/tools/page.rs"], [*READ, "local: identity", *STORAGE_READER]),
        # Other tools code: the reader's rows only.
        (["crates/fyrr-reader/src/tools/aggregate.rs"], READ),
        (
            ["crates/fyrr-reader/src/serve/preparation.rs"],
            [*READ, "local: identity", *STORAGE_READER],
        ),
        # The storage requests and the local store: every `local storage` row.
        (["crates/fyrr-storage/src/lib.rs"], READ + STORAGE_READER + WRITER),
        (["crates/fyrr-storage/src/local.rs"], READ + STORAGE_READER + WRITER),
        # Left out for wall time: other storage modules.
        (["crates/fyrr-storage/src/conditional.rs"], READ),
        # A generation's open and its Lance dataset: the reader's `local storage`
        # rows, whose prewarm and request budgets count what they read.
        (["crates/fyrr-reader/src/search/open.rs"], READ + STORAGE_READER),
        # The serving head's cache: the reader's `local storage` rows, which
        # read the head under running version checks.
        (["crates/fyrr-reader/src/head_cache.rs"], READ + STORAGE_READER),
        (["crates/fyrr-reader/src/head_cache/order.rs"], READ + STORAGE_READER),
        (["crates/fyrr-reader/src/shared.rs"], READ + STORAGE_READER),
        (["crates/fyrr-storage/src/dataset.rs"], READ + STORAGE_READER),
        (
            ["crates/fyrr-writer/src/maintenance.rs", "crates/fyrr-writer/src/apply/row_state.rs"],
            ["local: maintenance", "local: incremental"],
        ),
        # Writer code only the writer's `local storage` rows run: no reader
        # case copies a namespace.
        (["crates/fyrr-writer/src/commit/copy.rs"], WRITER),
        # The writer service: `reader requests` publishes through it too.
        (["crates/fyrr-writer/src/serve.rs"], ["local storage: reader requests", *WRITER]),
        # Group commit runs on every `writer commit`, which every reader row
        # runs (`commit_one`, `native::ContentWork::open`).
        # It and the commit's indexes time the stages `publication_lifecycle`
        # checks.
        (["crates/fyrr-writer/src/commit/group.rs"], STORAGE_READER + WRITER + LIFECYCLE),
        (["crates/fyrr-writer/src/commit/indexes.rs"], LIFECYCLE),
        # The step loop of a commit: `incremental::rights` judges each envelope
        # of a step.
        (
            ["crates/fyrr-writer/src/commit/group/native.rs"],
            [*STORAGE_READER, *WRITER, "local: incremental"],
        ),
        # What a commit step reads of the stored state, which
        # `storage_budget::writer_commands` counts.
        (
            ["crates/fyrr-writer/src/apply/content_apply.rs"],
            ["local storage: writer", "local: incremental"],
        ),
        # Syncing a source: every reader row syncs one too (`reader requests`
        # in `publish_kept` of `storage_budget`).
        (["crates/fyrr-writer/src/prepare.rs"], STORAGE_READER + WRITER),
        (["crates/fyrr-writer/src/prepare/page.rs"], STORAGE_READER + WRITER),
        (["crates/fyrr-writer/src/python/prepared.rs"], STORAGE_READER + WRITER),
        (
            ["crates/fyrr-writer/src/python/prepared/revisions.rs"],
            STORAGE_READER + WRITER,
        ),
        # `writer commit`, its lease and namespace create and delete: every
        # reader row runs them; `reader version checks` replaces a namespace
        # under a running reader (`mirror_identity`).
        (["crates/fyrr-writer/src/commit.rs"], STORAGE_READER + WRITER + LIFECYCLE),
        (["crates/fyrr-writer/src/lease.rs"], STORAGE_READER + WRITER),
        (["crates/fyrr-writer/src/commit/namespace.rs"], STORAGE_READER + WRITER),
        (
            ["crates/fyrr-writer/src/commit/namespace.rs", "crates/fyrr-writer/src/apply.rs"],
            [*STORAGE_READER, *WRITER, "local: incremental"],
        ),
        # Only the Keycloak fixture's cases read what a directory pull keeps.
        (["crates/fyrr-writer/src/directory_pull.rs"], ["external: keycloak"]),
        # Other Python and writer code has the quick tier only.
        (["crates/fyrr-writer/src/python/host.rs", "crates/fyrr-writer/src/worker.rs"], []),
        # Every publication writes its head through `commit/publication.rs`.
        (["crates/fyrr-writer/src/commit/publication.rs"], STORAGE_READER + WRITER),
        # The write API, direct commit and its schema checks: `reader requests`
        # writes through the API too.
        (["crates/fyrr-writer/src/write_api.rs"], ["local storage: reader requests", *WRITER]),
        (
            ["crates/fyrr-writer/src/write_api/execute.rs"],
            ["local storage: reader requests", *WRITER],
        ),
        (["crates/fyrr-writer/src/commit/direct.rs"], ["local storage: reader requests", *WRITER]),
        (
            ["crates/fyrr-writer/src/commit/group/schema.rs"],
            ["local storage: reader requests", *WRITER],
        ),
        # `local storage: reader version checks` runs one case of the
        # `maintenance` test module.
        (
            ["crates/fyrr/tests/dense_path/maintenance/staging.rs"],
            ["local storage: reader version checks", "local: maintenance"],
        ),
        (
            ["crates/fyrr/tests/dense_path/mirror_identity.rs"],
            ["local storage: reader version checks"],
        ),
        (
            ["crates/fyrr/tests/dense_path/api_keys.rs"],
            ["local: identity", "local storage: reader prewarm and API keys"],
        ),
        (["crates/fyrr/tests/dense_path/namespace_delete.rs"], ["local storage: writer"]),
        (["crates/fyrr/tests/dense_path/tools.rs"], ["local: tools"]),
        (["crates/fyrr/tests/dense_path/rerank.rs"], ["local: tools"]),
        (["crates/fyrr/tests/dense_path/http_mcp.rs"], ["local: identity"]),
        (
            ["crates/fyrr/tests/dense_path/directory_ops.rs"],
            ["local: identity", "external: keycloak"],
        ),
        (
            ["crates/fyrr/tests/dense_path/embedding.rs"],
            ["local: retrieval-publication", "local: tools"],
        ),
        (["crates/fyrr/tests/dense_path/incremental/chunks.rs"], ["local: incremental"]),
        (["crates/fyrr/tests/dense_path/incremental.rs"], ["local: incremental"]),
        (["crates/fyrr/tests/dense_path/index_errors.rs"], []),
        (["crates/fyrr/tests/dense_path/jira.rs"], ["local: jira"]),
        ([".github/actions/setup-forge/action.yml"], EVERY),
        (["scripts/ci-cases.json"], EVERY),
        (["crates/fyrr/tests/dense_path.rs"], EVERY),
        # A helper that more than one module uses lives in the harness.
        (["crates/fyrr/tests/dense_path/harness/hosts.rs"], EVERY),
        # The tool argument decoder is what `local: error-codes` exercises.
        (["crates/fyrr-core/src/mcp.rs"], ["local: error-codes"]),
        (["docs/connectors/jira.md", "CHANGELOG.md", "site/index.html"], []),
        # Each connector that has a row, and one that has none.
        (
            [
                f"connectors/src/fyrr_connectors/{path}"
                for path in (
                    "slack/listing.py",
                    "notion/connector.py",
                    "jira/connector.py",
                    "google_drive/feeds.py",
                    "github/feeds.py",
                )
            ],
            EVERY[-5:],
        ),
        (["connectors/src/fyrr_connectors/gitlab/connector.py"], []),
        (["crates/fyrr-writer/src/sync.rs", "crates/fyrr-core/src/config.rs"], []),
        ([], []),
    ],
    ids=[
        "reader",
        "reader-http",
        "reader-probe-walk",
        "reader-dense-lane",
        "reader-mirror",
        "reader-serve",
        "storage-tests",
        "reader-document-scan",
        "reader-filter-compiler",
        "reader-mirror-module",
        "reader-fetch",
        "reader-fetch-types",
        "reader-fetch-page",
        "reader-tools-other",
        "reader-preparation",
        "reader-storage",
        "reader-storage-local",
        "reader-storage-other",
        "reader-open",
        "reader-head-cache",
        "reader-head-cache-module",
        "reader-shared-future",
        "reader-dataset",
        "writer",
        "writer-copy",
        "writer-service",
        "writer-group-commit",
        "writer-commit-indexes",
        "writer-native-commit",
        "writer-content-apply",
        "writer-prepare",
        "writer-prepare-page",
        "writer-prepared",
        "writer-prepared-revisions",
        "writer-commit",
        "writer-lease",
        "writer-namespace",
        "writer-storage-and-incremental",
        "directory-pull",
        "writer-other",
        "writer-publication",
        "writer-api",
        "writer-api-module",
        "writer-direct",
        "writer-schema",
        "maintenance-tests",
        "mirror-identity-tests",
        "api-keys-tests",
        "namespace-delete-tests",
        "tools-tests",
        "rerank-tests",
        "http-mcp-tests",
        "directory-ops-tests",
        "embedding-tests",
        "incremental-tests",
        "incremental-module",
        "unmapped-tests",
        "connector-tests",
        "setup-forge",
        "ci-cases",
        "harness",
        "harness-module",
        "core-mcp",
        "docs",
        "connectors",
        "connector-without-a-row",
        "other",
        "none",
    ],
)
def test_changed_paths_select_their_rows(paths, selected):
    assert rows.select(paths) == selected


def test_every_selected_row_is_a_ci_row():
    metadata = subprocess.run(
        [str(ROOT / "scripts/ci-cases"), "metadata"], check=True, capture_output=True, text=True
    ).stdout
    local = {
        title: flag for _, _, title, flag in (line.split("\t") for line in metadata.splitlines())
    }
    assert {row for _, selected in rows.MAP for row in selected} <= local.keys()
    assert local["local storage: writer"] == local["local: incremental"] == "1"
    assert local["external: keycloak"] == local["real S3: coordination"] == "0"


def test_the_script_reads_paths_and_prints_one_row_per_line():
    answer = subprocess.run(
        [str(SCRIPT)],
        input="crates/fyrr-writer/src/apply.rs\n\ndocs/a.md\n",
        check=True,
        capture_output=True,
        text=True,
    )
    assert answer.stdout == "local: incremental\n"


def test_paths_separated_by_nul_may_hold_any_character():
    """`git diff --name-only` quotes a path that is not ASCII; with `-z` it
    does not, and the path selects its rows."""
    answer = subprocess.run(
        [str(SCRIPT), "-z"],
        input="docs/a b.md\0crates/fyrr-reader/src/search/žluťoučký.rs\0".encode(),
        check=True,
        capture_output=True,
    )
    assert answer.stdout.decode() == "local: retrieval-publication\nlocal: tools\n"


def test_nul_records_are_kept_as_they_are():
    """With `-z` a record is a whole file name: spaces around it are part of
    the name, and only empty records are dropped."""
    answer = subprocess.run(
        [str(SCRIPT), "-z"],
        input=b"\0 crates/fyrr-writer/src/apply.rs\0\0crates/fyrr-writer/src/maintenance.rs \0",
        check=True,
        capture_output=True,
    )
    # ` crates/...` is no path below `crates/`; `maintenance.rs ` is another file
    # than `maintenance.rs`, and no pattern names it.
    assert answer.stdout == b""
    answer = subprocess.run(
        [str(SCRIPT), "-z"],
        input=b"\0\0crates/fyrr-writer/src/apply/row state.rs\0",
        check=True,
        capture_output=True,
    )
    assert answer.stdout.decode() == "local: incremental\n"


def test_a_nul_record_of_whitespace_is_a_path():
    """A file name may be only spaces; NUL mode keeps it, line mode drops it."""
    assert rows.read(b"  \0\0crates/a.rs\0", nul=True) == ["  ", "crates/a.rs"]
    assert rows.read("  \n\u2003crates/a.rs\u2003\n".encode(), nul=False) == ["crates/a.rs"]


def test_every_path_of_a_long_diff_selects():
    """The script reads every path it is given, however many: one after 3,500
    others still selects its rows. The workflow gives it the whole git diff,
    which GitHub's `paths` filter would have cut at 3,000 files."""
    paths = [f"docs/page-{n}.md" for n in range(3500)] + ["crates/fyrr-writer/src/apply.rs"]
    answer = subprocess.run(
        [str(SCRIPT), "-z"],
        input="\0".join(paths).encode(),
        check=True,
        capture_output=True,
    )
    assert answer.stdout.decode() == "local: incremental\n"
