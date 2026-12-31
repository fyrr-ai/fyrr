"""One real writer cycle, including the optional independent reader mirror."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.skipif(not os.getenv("FYRR_BINARY"), reason="needs a full fyrr executable")
def test_compare():
    result = subprocess.check_output(
        [sys.executable, Path(__file__).with_name("compare.py"), "--quick"], text=True
    )
    legacy, tree = map(json.loads, result.splitlines())
    assert legacy["corpus"] == tree["corpus"]
    assert tree["symbols"] == 9 and tree["held_out"] == 4
    for run in (legacy, tree):
        assert run["readers"] == (2 if os.getenv("FYRR_READER_BIN") else 1)
        assert run["decoys"] == 9 and run["absent_hits"] == 1
        assert run["held_out"] <= run["exact"] <= 9
        assert [s["blobs"] for s in run["stages"]] == [8, 0, 1, 0, 0, 0]
        assert [s["actions"] for s in run["stages"]] == [8, 0, 1, 2, 1, 7]
        idle = run["stages"][1]
        assert idle["storage_writes"] == idle["writes"] == 0
