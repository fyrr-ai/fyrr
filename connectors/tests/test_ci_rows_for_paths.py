"""The full-tier rows a pull request's changed paths select."""

import importlib.machinery
import importlib.util
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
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
                "crates/fyrr-reader/src/reader/tests/authorization_cache_tests.rs",
                "docs/reader-writer.md",
            ],
            ["local: retrieval-publication", "local: tools"],
        ),
        (
            ["crates/fyrr-reader/src/http/mcp.rs"],
            ["local: retrieval-publication", "local: tools", "local: identity"],
        ),
        (
            ["crates/fyrr-writer/src/maintenance.rs", "crates/fyrr-writer/src/apply/row_state.rs"],
            ["local: maintenance", "local: incremental"],
        ),
        (["crates/fyrr/tests/dense_path/maintenance/staging.rs"], ["local: maintenance"]),
        (["crates/fyrr/tests/dense_path/tools.rs"], ["local: tools"]),
        (["crates/fyrr/tests/dense_path/rerank.rs"], ["local: tools"]),
        (["crates/fyrr/tests/dense_path/http_mcp.rs"], ["local: identity"]),
        (["crates/fyrr/tests/dense_path/directory_ops.rs"], ["local: identity"]),
        (
            ["crates/fyrr/tests/dense_path/embedding.rs"],
            ["local: retrieval-publication", "local: tools"],
        ),
        (["crates/fyrr/tests/dense_path/incremental/chunks.rs"], ["local: incremental"]),
        (["crates/fyrr/tests/dense_path/jira.rs"], []),
        (
            ["crates/fyrr/tests/dense_path.rs"],
            [
                "local: retrieval-publication",
                "local: tools",
                "local: identity",
                "local: maintenance",
                "local: incremental",
            ],
        ),
        (["docs/connectors/jira.md", "CHANGELOG.md", "site/index.html"], []),
        (["connectors/src/fyrr_connectors/jira/connector.py"], []),
        (["crates/fyrr-writer/src/sync.rs", "crates/fyrr-core/src/config.rs"], []),
        ([], []),
    ],
    ids=[
        "reader",
        "reader-http",
        "writer",
        "maintenance-tests",
        "tools-tests",
        "rerank-tests",
        "http-mcp-tests",
        "directory-ops-tests",
        "embedding-tests",
        "incremental-tests",
        "unmapped-tests",
        "harness",
        "docs",
        "connector",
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
    titles = {line.split("\t")[2] for line in metadata.splitlines()}
    assert {row for _, selected in rows.MAP for row in selected} <= titles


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
        input="docs/a b.md\0crates/fyrr-reader/src/reader/žluťoučký.rs\0".encode(),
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


def test_every_path_of_a_long_diff_selects():
    """The selection reads the whole diff: a path after the first 3,000 still
    selects its rows (GitHub's `paths` filter sees only the first 3,000)."""
    paths = [f"docs/page-{n}.md" for n in range(3500)] + ["crates/fyrr-writer/src/apply.rs"]
    answer = subprocess.run(
        [str(SCRIPT), "-z"],
        input="\0".join(paths).encode(),
        check=True,
        capture_output=True,
    )
    assert answer.stdout.decode() == "local: incremental\n"
