"""Opt-in integration test using the real local service and its responses."""

import os
from pathlib import Path

import pytest
import run_loom as loom


@pytest.mark.skipif(not os.getenv("LOOM_CHECKOUT"), reason="requires the pinned Loom checkout")
def test_loom_evidence():
    inventory, trees = loom.inputs()
    data = loom.run(Path(os.environ["LOOM_CHECKOUT"]).resolve(), trees)
    report = loom.score(inventory, trees, data)
    assert report["release"] == "open" and loom.exit_code(report) == 1
    assert report["counts"] == {
        "Loom": dict(passed=196, failed=80, partial=3, untested=720, unavailable=119),
        "Engram": dict(untested=59),
    }
    assert len(report["observations"]) == 138
    assert report["rows"]["Loom/a.unknown/discovery"] == "failed"
    assert report["rows"]["Loom/a.ipynb/text"] == "failed"
    assert report["rows"]["Loom/a.c/text"] == "passed"
    original = report["controls"]["private"]
    diagnostic = report["controls"]["diagnostic"]
    assert original["positive"] == "failed" and original["permitted"]["hits"] == 0
    assert original["permitted"]["read"] == "unavailable"
    assert original["status"] == "failed" and original["exact_denials"]
    assert diagnostic["status"] == "passed"

    # Corrupt only the second reader's revision and add metadata to one denial.
    _, second = data["results"]["matrix"]["a.c"]
    _, blocked = data["results"]["diagnostic"][loom.CONTROL]
    second[1][1]["results"][0]["indexed_commit"] = "stale"
    blocked[0][1]["detail"]["path"] = loom.CONTROL
    broken = loom.score(inventory, trees, data)
    assert broken["rows"]["Loom/a.c/text"] == "failed"
    assert broken["controls"]["diagnostic"]["status"] == "failed"
