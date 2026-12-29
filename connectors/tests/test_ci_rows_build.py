"""Only identical builds can supply the prebuilt test jobs."""

import io
import json
import shutil
import subprocess
import tarfile
from pathlib import Path

SCRIPT = Path(__file__).parents[2] / "scripts/ci-rows-build"


def test_missing_manifest_fails_the_shard_instead_of_running_no_rows(tmp_path):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    for name in ("ci", "lib.sh", "pins.env", "ci-cases", "ci-cases.json", "ci-shards.json"):
        shutil.copy(SCRIPT.parent / name, scripts)
    result = subprocess.run(
        ["scripts/ci", "--quick", "--prebuilt", "--case-shard=4/4", "--step=unit tests"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert "manifest.json" in result.stdout + result.stderr
    assert result.returncode != 0


def test_key_tracks_compiled_inputs_but_not_runtime_code(tmp_path):
    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    def commit(path):
        file = tmp_path / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("test")
        git("add", path)
        git("-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "-m", "test")
        return subprocess.check_output([SCRIPT, "key"], cwd=tmp_path)

    git("init")
    first = commit("crates/fyrr/src/main.rs")
    assert commit("connectors/src/fyrr_connectors/host.py") == first
    assert commit("docs/guide.md") == first
    for path in (
        "crates/fyrr-reader/build.rs",
        "fixtures/mcp/tools-list.json",
        "schemas/config.schema.json",
        "config/fyrr.example.toml",
        "docs/http-write.md",
        "connectors/src/fyrr_connectors/failure_codes.txt",
        "scripts/check-reader-only",
        "Cargo.lock",
    ):
        changed = commit(path)
        assert changed != first, path
        first = changed


def test_archive_requires_manifest_and_every_nonempty_executable(tmp_path):
    binaries = {variant: f"target/ci-build/{variant}/fyrr" for variant in ("full", "reader")}
    test = "target/debug/deps/integration-123"
    manifest = {
        "root": str(tmp_path),
        "binaries": binaries,
        "tests": {"integration": {"path": test}},
    }
    files = dict.fromkeys([*binaries.values(), test], b"executable")
    files["target/ci-build/manifest.json"] = json.dumps(manifest).encode()

    def valid(entries):
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w") as archive:
            for name, data in entries.items():
                member = tarfile.TarInfo(name)
                member.mode = 0o755
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
        return (
            subprocess.run([SCRIPT, "verify"], cwd=tmp_path, input=stream.getvalue()).returncode
            == 0
        )

    assert valid(files)
    for name in files:
        assert not valid({key: value for key, value in files.items() if key != name})
    assert not valid({**files, test: b""})
