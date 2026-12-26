"""Opt-in binary file formats for file sources. Discovery needs only the SDK."""

import os
import signal
import subprocess
import sys
from importlib.util import find_spec

from ._local_probe import SUBTITLES
from .config import ConfigModel, setting

TEXT = (".txt", ".md", *sorted(SUBTITLES))
FORMATS = (".pdf", ".docx", ".xlsx", ".pptx")


class FileScope(ConfigModel):
    include_documents: bool = setting(
        default=False, description="Also extract PDF, DOCX, XLSX and PPTX with the documents extra"
    )


def require_documents() -> None:
    if any(find_spec(lib) is None for lib in ("defusedxml", "openpyxl", "pypdf")):
        raise ImportError("document extraction needs fyrr-connectors[documents]")


def file_text(name: str, data: bytes | bytearray, limit: int) -> str:
    """Empty text removes a document. Rejected or timed-out files go to quarantine."""
    suffix = name.rsplit(".", 1)[1].lower()
    # Keep credentials and SDK protocol streams out of the parser process.
    env = {"OPENBLAS_NUM_THREADS": "1", "OPENPYXL_LXML": "False"}
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-m", "fyrr_connectors._extract", suffix, str(limit)],
            input=data,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=20,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return "\0"
    if sys.platform.startswith("linux") and result.returncode == -signal.SIGXCPU:
        return "\0"
    if result.returncode == 65:  # EX_DATAERR from _extract
        return "\0"
    if result.returncode or len(result.stdout) > limit:
        raise ValueError("document_worker_failed")
    return result.stdout.decode("utf-8")
