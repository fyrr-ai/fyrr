"""Package the full executable checked by scripts/release, without rebuilding it."""

import hashlib
import os
import sys
import tomllib
from base64 import urlsafe_b64encode
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def build(binary: Path, output: Path, glibc: str) -> None:
    version = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    sdk = tomllib.loads((ROOT / "connectors/pyproject.toml").read_text())["project"]
    tag = f"py3-none-manylinux_{glibc.replace('.', '_')}_{os.uname().machine}"
    info = f"fyrr-{version}.dist-info"
    metadata = f"""Metadata-Version: 2.4
Name: fyrr
Version: {version}
Summary: Search a local folder over MCP with fyrr
Description-Content-Type: text/markdown
License-Expression: Apache-2.0
License-File: LICENSE
License-File: NOTICE
Project-URL: Repository, https://github.com/fyrr-ai/fyrr
Requires-Python: {sdk["requires-python"]}
Requires-Dist: fyrr-connectors=={sdk["version"]}

Run `uvx fyrr mcp FOLDER` to serve a private folder over stdio.
"""
    record = []
    with ZipFile(output / f"fyrr-{version}-{tag}.whl", "w") as archive:

        def add(name: str, data: bytes, mode: int = 0o644) -> None:
            entry = ZipInfo(name)
            entry.external_attr = (0o100000 | mode) << 16
            archive.writestr(entry, data, compress_type=ZIP_DEFLATED)
            digest = urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
            record.append(f"{name},sha256={digest},{len(data)}\n")

        add("fyrr/__init__.py", (HERE / "fyrr/__init__.py").read_bytes())
        add("fyrr/fyrr", binary.read_bytes(), 0o755)
        for name in ("LICENSE", "NOTICE"):
            add(f"{info}/licenses/{name}", (ROOT / name).read_bytes())
        add(f"{info}/METADATA", metadata.encode())
        add(f"{info}/WHEEL", f"Wheel-Version: 1.0\nRoot-Is-Purelib: false\nTag: {tag}\n".encode())
        add(f"{info}/entry_points.txt", b"[console_scripts]\nfyrr = fyrr:main\n")
        record.append(f"{info}/RECORD,,\n")
        add(f"{info}/RECORD", "".join(record).encode())


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
