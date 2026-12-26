"""The reader image's Python scan passes only a complete listing with no match."""

import io
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

LIB = Path(__file__).parents[2] / "scripts/lib.sh"


def archive(tmp_path, *names):
    path = tmp_path / "image.tar"
    with tarfile.open(path, "w") as tar:
        for name in names:
            info = tarfile.TarInfo(name)
            info.size = 1
            tar.addfile(info, io.BytesIO(b"x"))
    return path


def scan(producer, limit=""):
    """Runs scripts/images' check: the scan must succeed and list nothing."""
    script = f"""source {LIB}
{limit}
files="$(archive_python_files {producer})" || {{ echo "scan failed"; exit 3; }}
[[ -z "$files" ]] || {{ echo "found: $files"; exit 4; }}
echo clean
"""
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
    return result.returncode, result.stdout.strip()


def test_a_clean_archive_passes(tmp_path):
    path = archive(tmp_path, "usr/bin/fyrr", "etc/passwd", "usr/share/doc/python-notes.txt")
    assert scan(f"cat {path}") == (0, "clean")


@pytest.mark.parametrize(
    "name",
    [
        "usr/bin/python3",
        "usr/bin/python3.12",
        "usr/lib/libpython3.12.so.1.0",
        "opt/čeština/python3",
    ],
)
def test_a_python_file_fails(tmp_path, name):
    path = archive(tmp_path, "usr/bin/fyrr", name)
    assert scan(f"cat {path}") == (4, f"found: {name}")


def test_malformed_archive_data_fails(tmp_path):
    path = tmp_path / "image.tar"
    path.write_bytes(b"not a tar archive\n" * 100)
    assert scan(f"cat {path}")[0] == 3


@pytest.mark.parametrize("producer", ["cat {path}; exit 1", "exit 1"])
def test_a_failing_producer_fails_even_with_a_clean_archive(tmp_path, producer):
    path = archive(tmp_path, "usr/bin/fyrr")
    assert scan(f"bash -c '{producer.format(path=path)}'")[0] == 3


def test_a_large_listing_is_scanned_when_no_temporary_file_can_be_written(tmp_path):
    # A listing over the pipe size once went through a here-string temp file; a
    # failed write skipped grep and passed the image.
    names = [f"usr/share/doc/file-{index:05}.txt" for index in range(4000)]
    path = archive(tmp_path, *names, "usr/bin/python3")
    assert scan(f"cat {path}", limit="ulimit -f 0") == (4, "found: usr/bin/python3")


def test_padding_after_the_end_of_archive_passes(tmp_path):
    # tar -t stops at the end-of-archive marker; an unread tail must not kill
    # the producer with SIGPIPE and fail a clean image.
    path = archive(tmp_path, "usr/bin/fyrr")
    assert scan(f"bash -c 'cat {path}; head -c 50000000 /dev/zero'") == (0, "clean")


REPO = Path(__file__).parents[2]
# Records every call; `create` hands out container-1, container-2, ... and `cp`
# copies the supplied binary out, fails, or copies other bytes, as told.
DOCKER = """#!/usr/bin/env bash
echo "$*" >> "$FAKE_ROOT/events"
case "$1" in
  create)
    count=$(( $(cat "$FAKE_ROOT/created" 2>/dev/null || echo 0) + 1 ))
    echo "$count" > "$FAKE_ROOT/created"
    if [[ "$2" == --cidfile ]]; then printf 'container-%s' "$count" > "$3"; fi
    # Interrupted once the container exists, before its id is printed.
    [[ "$FAKE_CREATE" != interrupted ]] || exit 130
    echo "container-$count" ;;
  cp)
    [[ "$FAKE_COPY" != fails ]] || { echo 'Error: copy failed' >&2; exit 1; }
    source="$FAKE_BINARIES/${4##*/packaged-}"
    [[ "$FAKE_COPY" != differs ]] || source=/dev/null
    cp "$source" "$4" ;;
  image)
    [[ "$*" == *io.modelcontextprotocol.server.name* ]] || exit 1
    echo io.github.fyrr-ai/fyrr ;;
esac
"""


def images(tmp_path, copy, create="succeeds"):
    """Runs the real scripts/images --binaries in a disposable checkout up to
    the wheel build, which fails, with a recording Docker substitute."""
    root = tmp_path / "repo"
    (root / "scripts").mkdir(parents=True)
    (root / "server.json").write_bytes((REPO / "server.json").read_bytes())
    for name in ("images", "lib.sh", "pins.env"):
        (root / "scripts" / name).write_bytes((REPO / "scripts" / name).read_bytes())
    (root / "scripts/check-chart").write_text("#!/bin/sh\n")
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "docker").write_text(DOCKER)
    (tools / "uv").write_text("#!/bin/sh\nexit 1\n")
    binaries = tmp_path / "binaries"
    binaries.mkdir()
    for name in ("fyrr", "fyrr-reader"):
        (binaries / name).write_text(f"{name} binary\n")
    executables = [*binaries.iterdir(), *tools.iterdir(), root / "scripts/images"]
    for path in [*executables, root / "scripts/check-chart"]:
        path.chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{tools}:{os.environ['PATH']}",
        "CARGO_HOME": str(root / "no-cargo"),
        "FAKE_ROOT": str(root),
        "FAKE_BINARIES": str(binaries),
        "FAKE_COPY": copy,
        "FAKE_CREATE": create,
    }
    result = subprocess.run(
        [str(root / "scripts/images"), "--binaries", str(binaries)],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    events = (root / "events").read_text().splitlines()
    created = [f"container-{n}" for n in range(1, int((root / "created").read_text()) + 1)]
    return result, events, created


@pytest.mark.parametrize("copy", ["fails", "differs", "succeeds"])
def test_each_copy_container_is_removed_once(tmp_path, copy):
    result, events, created = images(tmp_path, copy)
    # The run stops at the copy check, or at the stand-in wheel build after it.
    assert result.returncode != 0
    removed = [event.split()[-1] for event in events if event.startswith("rm ")]
    assert sorted(removed) == created
    if copy == "fails":
        assert created == ["container-1"]
        assert "Error: copy failed" in result.stderr
    elif copy == "differs":
        assert created == ["container-1"]
        assert "does not contain" in result.stderr
    else:
        assert created == ["container-1", "container-2"]
        assert result.stdout.count("packages the prebuilt") == 2
        assert "building examples/markdown-provider failed" in result.stderr


def test_a_container_whose_create_is_interrupted_is_removed(tmp_path):
    """docker create stopped after the container exists and before it printed
    its id: the id file still names the container, and cleanup removes it."""
    result, events, created = images(tmp_path, "succeeds", create="interrupted")
    assert result.returncode != 0
    assert created == ["container-1"]
    assert [event.split()[-1] for event in events if event.startswith("rm ")] == created
