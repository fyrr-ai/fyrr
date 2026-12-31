"""A local `file://` deployment for the whole session, started by examples/guides/start."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
# The guides' start script exports these. The script then waits for the end of its standard
# input, and stops fyrr and removes its directory.
START = (
    "source examples/guides/start || exit 1; "
    'printf "%s\\n" "$READER" "$WRITER" "$ADMIN_KEY" "$READ_KEY" "$BOB_KEY"; '
    "read -r _; fyrr_stop"
)

# A client that writes waits as long as the writer may take to answer: a write waits behind the
# publication or maintenance step in progress, and the writer answers it within 10 minutes, with
# `503 busy` or `503 outcome_unknown` when it is not published by then (docs/http-write.md, the
# writer's `ANSWER_DEADLINE`). The client's default of 30 s covers the 10 s deadline of a read only.
WRITE_TIMEOUT = 600.0 + 30.0


class FixtureKey(str):
    """Keep values out of pytest's argument and subprocess environment displays."""

    def __repr__(self) -> str:
        return "<fixture key>"


@dataclass(frozen=True)
class Deployment:
    reader_url: str
    writer_url: str
    # Keys stay out of the repr: pytest prints it in a failure, and CI logs are public.
    admin_key: str = field(repr=False)
    read_key: str = field(repr=False)
    bob_key: str = field(repr=False)


@pytest.fixture(scope="session")
def deployment() -> Iterator[Deployment]:
    if shutil.which("fyrr") is None:
        pytest.fail("no `fyrr` on PATH: build it, or run `scripts/ci --step='python client'`")
    process = subprocess.Popen(
        ["bash", "-c", START],
        cwd=ROOT,
        # All tests share the same reader keys and their per-minute allowances.
        env={**os.environ, "FYRR_GUIDE_READER_RPM": "10000"},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    values = [process.stdout.readline().strip() for _ in range(5)]
    try:
        if not all(values):
            pytest.fail(f"fyrr did not start (exit {process.poll()}); see its log above")
        yield Deployment(*values)
    finally:
        if process.stdin:
            process.stdin.close()
        process.wait(timeout=60)
