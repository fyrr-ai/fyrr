"""Opt-in binary file formats for file sources. Discovery needs only the SDK."""

import subprocess
import sys
from importlib.util import find_spec


def file_text(name: str, data: bytes | bytearray, limit: int) -> str:
    """Only call for an accepted file. A bad document quarantines its own root."""
    if any(find_spec(lib) is None for lib in ("defusedxml", "openpyxl", "pypdf")):
        raise ImportError("document extraction needs fyrr-connectors[documents]")
    suffix = name.rsplit(".", 1)[1].lower()
    try:
        # Keep credentials and SDK protocol streams out of the parser process.
        result = subprocess.run(
            [sys.executable, "-I", "-m", "fyrr_connectors._extract", suffix, str(limit)],
            input=data,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=20,
            env={"OPENBLAS_NUM_THREADS": "1", "OPENPYXL_LXML": "False"},
        )
    except subprocess.TimeoutExpired:
        return "\0"
    if result.returncode == 0 and result.stdout.strip() and len(result.stdout) <= limit:
        return result.stdout.decode("utf-8")
    if result.returncode == 1:
        raise ValueError("document_worker_failed")
    return "\0"
