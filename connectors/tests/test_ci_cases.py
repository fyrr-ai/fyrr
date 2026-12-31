"""The CI ownership guard must not let a test fall out of every row."""

import asyncio
import importlib.machinery
import importlib.util
import json
import os
import shutil
import subprocess
import sys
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


def test_sdk_batches_keep_files_and_conftests_together_and_report_every_result(tmp_path):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    for name in ("ci", "ci-cases", "ci-cases.json", "lib.sh", "pins.env"):
        shutil.copy(SCRIPT.with_name(name), scripts)
    sdk = tmp_path / "connectors"
    tests = sdk / "tests"
    tests.mkdir(parents=True)
    # Use the running SDK's pytest from PATH in an empty, offline uv project.
    (sdk / "pyproject.toml").write_text('[project]\nname = "sample"\nversion = "1"\n')
    env = dict(
        os.environ,
        GITHUB_JOB="quick-checks",
        FYRR_CI_LOG_DIR=str(tmp_path / "logs"),
        UV_OFFLINE="1",
        PYTEST_ADDOPTS="",
        UV_PYTHON=sys.executable,
        UV_PROJECT_ENVIRONMENT=str(sdk / ".venv"),
        PATH=f"{Path(sys.executable).parent}:{os.environ['PATH']}",
    )
    subprocess.run(["uv", "lock"], cwd=sdk, env=env, check=True)
    (tests / "test_new.py").write_text(
        "import pytest\nseen = []\n@pytest.mark.parametrize('i', range(2))\n"
        "def test_new(i):\n    seen.append(i)\n    assert len(seen) == i + 1\n"
    )
    (tests / "test_fail.py").write_text("def test_fail(): assert False\n")
    (tests / "test_skip.py").write_text(
        "import pytest\n@pytest.mark.skip(reason='exercise CI reporting')\ndef test_skip(): pass\n"
    )
    for package in ("one", "two"):
        path = tests / package
        path.mkdir()
        (path / "conftest.py").write_text("seen = []\n")
        for i in range(2):
            (path / f"test_{package}_{i}.py").write_text(
                "from conftest import seen\ndef test_shared():\n"
                f"    seen.append({i})\n    assert len(seen) == {i + 1}\n"
            )
    result = subprocess.run(
        ["bash", "scripts/ci", "--prebuilt", "--row=python-sdk"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    logs = tmp_path / "logs"
    log = (logs / "01-python-connector-sdk.log").read_text()
    assert log.count("test session starts") == 5, log
    for path in tests.rglob("test_*.py"):
        assert log.count(f"{path.relative_to(sdk)} ") == 1, log
    assert "1 selected cases, process exited 1" in log
    assert "expected 1 passed cases, got []" in log
    summary = (logs / "summary.txt").read_text()
    assert "python connector SDK FAIL 6 1 1 " in " ".join(summary.split()), summary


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


@pytest.mark.parametrize("override,expected", [(None, "0"), ("1", "1")])
def test_build_helpers_default_mbx_cache_links_off(override, expected):
    root = Path(__file__).parents[2]
    env = {k: v for k, v in os.environ.items() if k != "MBX_CACHE_LINKS"}
    if override is not None:
        env["MBX_CACHE_LINKS"] = override
    shell = subprocess.run(
        ["bash", "-c", 'source scripts/lib.sh && printf %s "${MBX_CACHE_LINKS:-}"'],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert shell.stdout == expected
    py = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import importlib.machinery as im, importlib.util as iu, os; "
                "l = im.SourceFileLoader('ci_cases', 'scripts/ci-cases'); "
                "m = iu.module_from_spec(iu.spec_from_loader('ci_cases', l)); "
                "l.exec_module(m); "
                "print(os.environ.get('MBX_CACHE_LINKS', ''), end='')"
            ),
        ],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert py.stdout == expected


def test_local_and_opted_in_ci_builds_reserve_cores_for_forge_except_release(tmp_path):
    mbx = tmp_path / "mbx"
    mbx.write_text('#!/bin/sh\ntest -z "$RUSTC_WRAPPER" || exit 1\nprintf "%s\\n" "$@"\n')
    mbx.chmod(0o755)
    env = dict(
        os.environ,
        CARGO_HOME=str(tmp_path),
        PATH=f"{tmp_path}:{os.environ['PATH']}",
        RUSTC_WRAPPER="other",
    )

    def build(*args, hosted="false", ci_forge=""):
        return subprocess.check_output(
            [
                "bash",
                "-c",
                'source scripts/lib.sh; ensure_tool() { test "$1" = forge; }; cargo "$@"',
                "test",
                *args,
            ],
            cwd=SCRIPT.parents[1],
            env=dict(env, GITHUB_ACTIONS=hosted, FYRR_CI_FORGE=ci_forge),
            text=True,
        ).splitlines()

    for command in ("build", "test", "check", "clippy", "mutants"):
        args = [command, "--locked"]
        local = build(*args)
        assert local[0] == "reserve" and "--no-llvm-fallback" in local
        assert local[-2:] == args
        assert build(*args, hosted="true") == args
        assert build(*args, hosted="true", ci_forge="1") == local
    for jobs in (["--jobs", "1"], ["--jobs=1"], ["-j1"], ["-vj1"]):
        assert build("build", *jobs)[:3] == ["reserve", "--cpus", "1"]
    for flags in (["--release"], ["-r"], ["-qr"], ["--profile=release"], ["--profile", "release"]):
        assert build("build", *flags) == ["build", *flags]
        assert build("build", *flags, hosted="true", ci_forge="1") == ["build", *flags]
    assert build("test", "--", "--release")[0] == "reserve"


def test_shard_rows_partitions_every_row_once_and_balances_load():
    expanded = {
        "a": {"cases": {"c1": {"tier": "quick", "seconds": 100.0}}},
        "b": {"cases": {"c2": {"tier": "quick", "seconds": 90.0}}},
        "c": {"cases": {"c3": {"tier": "quick", "seconds": 80.0}}},
        "d": {"cases": {"c4": {"tier": "quick", "seconds": 30.0}}},
        "e": {"cases": {"c5": {"tier": "quick", "seconds": 20.0}}},
    }
    rows = ["a", "b", "c", "d", "e"]
    parts = [ci_cases.shard_rows(expanded, rows, idx, 3) for idx in (1, 2, 3)]
    flat = [row for part in parts for row in part]
    assert sorted(flat) == rows
    assert len(flat) == len(set(flat))
    loads = [
        sum(d["seconds"] for r in part for d in expanded[r]["cases"].values()) for part in parts
    ]
    assert max(loads) - min(loads) <= 20.0
    with pytest.raises(ValueError, match="shard"):
        ci_cases.shard_rows(expanded, rows, 4, 3)


def test_doctor_prebuilt_accepts_flag_without_rustup(tmp_path):
    for name in ("scripts", "connectors", "mise.toml"):
        (tmp_path / name).symlink_to(SCRIPT.parents[1] / name)
    rustc = tmp_path / "rustc"
    rustc.write_text("#!/bin/sh\ntouch rustc-called\n")
    rustc.chmod(0o755)
    logs = tmp_path / "logs"
    result = subprocess.run(
        ["bash", "scripts/ci", "--quick", "--prebuilt", "--step=doctor"],
        cwd=tmp_path,
        env={
            **os.environ,
            "FYRR_CI_REVISION": "test",
            "FYRR_CI_LOG_DIR": str(logs),
            "CARGO_HOME": str(tmp_path),
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    doctor = (logs / "01-doctor.log").read_text()
    assert "Rust toolchain" not in doctor
    assert "doctor: OK" in doctor
    assert not (tmp_path / "rustc-called").exists()
    assert "commit test  prebuilt" in (logs / "summary.txt").read_text()


def test_pool_fails_a_stuck_worker_even_after_libtest_passes(tmp_path, monkeypatch, capsys):
    # Simulate a worker stuck writing its summary, exiting cleanly on TERM.
    worker = tmp_path / "mbx"
    worker.write_text(
        '#!/bin/sh\ntrap "exit 0" TERM\necho ok example > "$FYRR_CI_LOG_DIR/group.libtest"\n'
        "sleep 3\n"
    )
    worker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    monkeypatch.setenv("FYRR_CI_TIER", "quick")
    monkeypatch.setattr(ci_cases, "REPORT_SECONDS", 0.1)
    monkeypatch.setattr(ci_cases, "WORKER_SECONDS", {"quick": 0.5})
    cases = {"group/example": {**QUICK, "seconds": 0}}
    row = {"kind": "rust", "title": "sample", "cases": cases}
    asyncio.run(ci_cases.pool({"sample": row}, tmp_path, 1, ["sample"]))
    [result] = json.loads((tmp_path / "sample/cases.json").read_text())
    assert result["status"] == "FAIL" and "timed out" in result["reason"]
    progress = capsys.readouterr().err
    assert "ci-worker sample waiting" in progress and "group/example" in progress
    assert "timed out" in progress and "worker exit, 0/1 pending" in progress


def test_hash_sharding_partitions_cases_once_and_keeps_child_parents_together():
    prefix = "full:fyrr:test:integration/dense_path::mod::"
    cases = {f"{prefix}case_{i}": False for i in range(12)}
    child = f"{prefix}child"
    cases[child] = False
    manifest = {
        "row": {
            "title": "local: mod",
            "kind": "rust",
            "shards": 3,
            "owns": {prefix: {"tier": "full", "seconds": 1}},
            "children": {
                child: {
                    "tier": "full",
                    "parents": [f"{prefix}case_0", f"{prefix}case_1"],
                }
            },
        }
    }
    ci_cases.validate(manifest, cases)
    sharded = ci_cases.expand_sharded(manifest, cases)[0]
    assert list(sharded) == ["row-1", "row-2", "row-3"]
    seen = [c for spec in sharded.values() for c in [*spec["cases"], *spec.get("children", {})]]
    assert sorted(seen) == sorted(cases)
    holders = [r for r, spec in sharded.items() if child in spec.get("children", {})]
    assert len(holders) == 1
    assert {f"{prefix}case_0", f"{prefix}case_1"} <= sharded[holders[0]]["cases"].keys()
