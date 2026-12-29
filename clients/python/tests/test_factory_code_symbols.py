"""Run the symbol fixtures with the locked producer and both CLI builds."""

import os
import shutil
import subprocess
from pathlib import Path

from .conftest import ROOT


def test_factory_code_symbols() -> None:
    full = os.environ.get("FYRR_BIN") or shutil.which("fyrr")
    assert full, "set FYRR_BIN or put the full build on PATH"
    reader = os.environ.get("FYRR_READER_BIN") or Path(full).resolve().parents[1] / "reader/fyrr"
    subprocess.run(
        [
            "uv",
            "run",
            "--locked",
            "--all-extras",
            "pytest",
            "-q",
            "../examples/software-factory/code_symbols",
        ],
        cwd=ROOT / "connectors",
        env=dict(os.environ, FYRR_BIN=full, FYRR_READER_BIN=str(reader)),
        check=True,
        timeout=180,
    )
