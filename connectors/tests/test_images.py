"""The reader image's Python scan passes only a complete listing with no match."""

import io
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


def scan(producer):
    """Runs scripts/images' check: the scan must succeed and list nothing."""
    script = f"""source {LIB}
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
    ["usr/bin/python3", "usr/bin/python3.12", "usr/lib/libpython3.12.so.1.0", "opt/čeština/python3"],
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
