"""The CI ownership guard must not let a test fall out of every row.

A published executable must keep its bytes under the cases that run it.
"""

import errno
import importlib.machinery
import importlib.util
import os
import shutil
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


def mode(path):
    return path.stat().st_mode & 0o777


@pytest.fixture
def built(tmp_path):
    """An executable as the linker leaves it, and the snapshot name of its variant."""
    source = tmp_path / "debug/fyrr"
    source.parent.mkdir()
    shutil.copyfile("/bin/bash", source)
    source.chmod(0o775)
    return source, tmp_path / "ci-build/full/fyrr"


def rebuild(source):
    source.unlink()
    source.write_text("#!/bin/sh\necho rebuilt\n")
    source.chmod(0o775)


def output(snapshot, *args):
    return subprocess.run([snapshot, *args], check=True, capture_output=True, text=True).stdout


def test_a_snapshot_is_a_read_only_link_to_the_executable(built):
    source, snapshot = built
    ci_cases.publish(source, snapshot)
    inode = source.stat().st_ino
    assert (snapshot.stat().st_ino, mode(snapshot)) == (inode, 0o555)
    ci_cases.publish(source, snapshot)
    assert snapshot.stat().st_ino == inode
    assert [path.name for path in snapshot.parent.iterdir()] == ["fyrr"]
    if os.geteuid():
        with pytest.raises(PermissionError):
            source.open("r+b")


def test_a_running_or_open_snapshot_keeps_its_bytes_across_a_rebuild(built):
    source, snapshot = built
    ci_cases.publish(source, snapshot)
    old = source.read_bytes()
    running = subprocess.Popen(
        [snapshot, "-c", "read line; echo $line"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    with snapshot.open("rb") as held, running:
        rebuild(source)
        assert snapshot.read_bytes() == old
        ci_cases.publish(source, snapshot)
        assert held.read() == old
        assert running.communicate("old\n")[0] == "old\n"
    assert snapshot.samefile(source)
    assert output(snapshot) == "rebuilt\n"


def test_a_snapshot_of_a_restored_executable_survives_the_store(built, tmp_path):
    source, snapshot = built
    store, other = tmp_path / "object", tmp_path / "other-checkout"
    source.chmod(0o555)
    store.hardlink_to(source)
    other.hardlink_to(source)
    ci_cases.publish(source, snapshot)
    assert snapshot.samefile(store)
    assert mode(store) == mode(other) == 0o555
    for name in (store, other, source):
        name.unlink()
    assert output(snapshot, "-c", "echo old") == "old\n"


@pytest.mark.parametrize("old", ["symlink", "dangling", "unreadable", "corrupt", "temporary"])
def test_publishing_replaces_what_it_finds(built, old):
    source, snapshot = built
    snapshot.parent.mkdir(parents=True)
    if old == "symlink":
        snapshot.symlink_to(source)
    elif old == "dangling":
        snapshot.symlink_to("missing")
    elif old == "temporary":
        snapshot.with_suffix(".tmp").write_text("a killed build left this")
    else:
        snapshot.write_bytes(bytes(source.stat().st_size))
        snapshot.chmod(0 if old == "unreadable" else 0o555)
    ci_cases.publish(source, snapshot)
    assert not snapshot.is_symlink()
    assert snapshot.samefile(source)
    assert [path.name for path in snapshot.parent.iterdir()] == ["fyrr"]
    assert output(snapshot, "-c", "echo old") == "old\n"


def test_an_interrupted_publication_leaves_the_old_snapshot(built, monkeypatch):
    source, snapshot = built
    ci_cases.publish(source, snapshot)
    old = snapshot.read_bytes()
    rebuild(source)
    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(Path, "replace", lambda *_: (_ for _ in ()).throw(KeyboardInterrupt))
        ci_cases.publish(source, snapshot)
    assert snapshot.read_bytes() == old
    ci_cases.publish(source, snapshot)
    assert snapshot.samefile(source)
    assert [path.name for path in snapshot.parent.iterdir()] == ["fyrr"]


def test_another_file_system_gets_a_private_copy(built, monkeypatch):
    source, snapshot = built

    def refuse(self, target):
        raise OSError(errno.EXDEV, os.strerror(errno.EXDEV))

    monkeypatch.setattr(Path, "hardlink_to", refuse)
    ci_cases.publish(source, snapshot)
    assert not snapshot.samefile(source)
    assert snapshot.read_bytes() == source.read_bytes()
    assert mode(snapshot) == 0o555
    assert output(snapshot, "-c", "echo old") == "old\n"
