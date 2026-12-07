"""The CI ownership guard must not let a test fall out of every row."""

import importlib.machinery
import importlib.util
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[2] / "scripts/ci-cases"
loader = importlib.machinery.SourceFileLoader("ci_cases", str(SCRIPT))
ci_cases = importlib.util.module_from_spec(importlib.util.spec_from_loader("ci_cases", loader))
loader.exec_module(ci_cases)

SDK = "python:connectors/tests/test_a.py::test_a"
LISTING = "python:examples/markdown-provider/tests/test_listing.py::test_listing_is_complete"
EXAMPLE = "python:examples/markdown-provider/tests/test_other.py::test_other"
QUICK = {"tier": "quick"}


def python_rows(moved):
    return {
        "python-sdk": {
            "title": "sdk",
            "kind": "python",
            "owns": {"python:connectors/": QUICK},
            **({"cases": {LISTING: QUICK}} if moved else {}),
        },
        "python-example": {
            "title": "example",
            "kind": "python",
            "owns": {"python:examples/markdown-provider/": QUICK},
        },
    }


def test_a_row_runs_every_python_project_it_owns_tests_from():
    manifest = python_rows(moved=True)
    actual = {SDK: False, LISTING: False, EXAMPLE: False}
    ci_cases.validate(manifest, actual)
    rows = ci_cases.expand(manifest, actual)[0]
    assert set(rows["python-sdk"]["cases"]) == {SDK, LISTING}
    assert set(rows["python-example"]["cases"]) == {EXAMPLE}
    for row, spec in manifest.items():
        directories = ci_cases.python_directories(spec)
        for case in rows[row]["cases"]:
            assert any(case.startswith(f"python:{directory}/") for directory in directories)


def test_a_case_cannot_be_both_a_case_and_a_child_of_one_row():
    prefix = "full:fyrr:test:integration/dense_path::mod::"
    case = f"{prefix}parent"
    manifest = {
        "units": {
            "title": "units",
            "kind": "rust",
            "owns": {prefix: {"tier": "quick", "seconds": 0}},
            "cases": {case: {"tier": "full", "seconds": 0}},
            "children": {case: {"tier": "full", "parents": [case]}},
        }
    }
    with pytest.raises(ValueError, match="duplicate owner"):
        ci_cases.validate(manifest, {case: False})


@pytest.mark.parametrize("undeclared", ["probe.rs", "probe/main.rs"])
def test_every_test_file_is_declared_in_the_integration_root(tmp_path, undeclared):
    tests = tmp_path / "fyrr/tests"
    for name in ("cli.rs", "common/mod.rs", "support/shared.rs"):
        (tests / name).parent.mkdir(parents=True, exist_ok=True)
        (tests / name).touch()
    (tests / "integration.rs").write_text("mod cli;\nmod common;\n")
    ci_cases.check_test_modules(tmp_path)
    (tests / undeclared).parent.mkdir(exist_ok=True)
    (tests / undeclared).touch()
    with pytest.raises(ValueError, match="fyrr/tests/probe"):
        ci_cases.check_test_modules(tmp_path)


def test_a_case_module_takes_shared_helpers_from_the_harness_only(tmp_path):
    for name in ("reads.rs", "writes.rs", "writes/retries.rs", "harness/hosts.rs"):
        (tmp_path / name).parent.mkdir(exist_ok=True)
        (tmp_path / name).write_text("use super::hosts::command;\nuse super::super::writes::put;\n")
    ci_cases.check_shared_helpers(tmp_path)
    (tmp_path / "reads.rs").write_text("use super::writes::put;\n")
    with pytest.raises(ValueError, match=r"reads\.rs: writes"):
        ci_cases.check_shared_helpers(tmp_path)


def test_every_error_code_is_named_by_a_test_or_listed(tmp_path):
    files = {
        "crates/fyrr-writer/src/error.rs": (
            'writer_errors! {\n    Alpha => ("alpha_failed", false),\n'
            '    Beta => ("beta_failed", true),\n}\n'
        ),
        "crates/fyrr-reader/src/error.rs": 'errors! {\n    Gamma => ("gamma_failed", Busy),\n}\n',
        # A code in production code is not a test of it; one in a test module is.
        "crates/fyrr-writer/src/lib.rs": (
            'fn raise() -> &\'static str { "alpha_failed" }\n#[cfg(test)]\nmod tests {\n'
            '    fn raises() { assert_eq!(code(), "beta_failed"); }\n}\n'
        ),
    }
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    listed = tmp_path / "untested.txt"
    with pytest.raises(ValueError, match=r"ReaderError::gamma_failed.*WriterError::alpha_failed"):
        ci_cases.check_error_codes(tmp_path, listed)
    listed.write_text("WriterError::alpha_failed\nReaderError::gamma_failed\n")
    ci_cases.check_error_codes(tmp_path, listed)
    listed.write_text(
        "WriterError::alpha_failed\nReaderError::gamma_failed\nWriterError::beta_failed\n"
    )
    with pytest.raises(ValueError, match="WriterError::beta_failed"):
        ci_cases.check_error_codes(tmp_path, listed)
    # A variant behind a crate path is named, as it is without one.
    (tmp_path / "crates/fyrr/tests").mkdir(parents=True)
    (tmp_path / "crates/fyrr/tests/path.rs").write_text(
        "fn is() { assert_eq!(run(), Err(fyrr_writer::WriterError::Alpha)); }\n"
    )
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    listed.write_text("ReaderError::gamma_failed\nWriterError::alpha_failed\n")
    with pytest.raises(ValueError, match=r"remove them.*WriterError::alpha_failed"):
        ci_cases.check_error_codes(tmp_path, listed)
