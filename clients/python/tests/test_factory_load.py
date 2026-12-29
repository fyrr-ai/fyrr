"""Run the public load replay with the same full executable as the guides."""

import json
import runpy
import subprocess
import sys

import pytest

from .conftest import ROOT

SCRIPT = ROOT / "examples/software-factory/load/replay.py"


def test_factory_load() -> None:
    raw = subprocess.check_output([sys.executable, str(SCRIPT)], cwd=ROOT, timeout=180, text=True)
    assert not any(token in raw for token in ("Verdict", "team0", "load0", "grp:", "fyrr_key_"))
    report = json.loads(raw)
    for mode in ("identical", "mixed"):
        results = report[mode]
        assert [row["workers"] for row in results["rows"]] == [1, 5, 30]
        assert results["break_even"] == {"export": "not_reached", "native": "not_reached"}
        for row in results["rows"]:
            n = row["workers"]
            groups = min(n, 5) if mode == "mixed" else 1
            revoked = n // groups
            for arm in ("fyrr", "export", "native"):
                run = row["arms"][arm]
                pages = groups + 1 if arm == "native" else 1
                assert run["rest"] == dict(
                    cold_import=pages,
                    idle_sync=pages,
                    permission_checks=3 * pages,
                    content_updates=pages,
                )
                assert run["ci"] == {"checks": 1, "retries": 1}
                assert run["quality"] and run["accepted"] == 6 * n - revoked
                assert run["correct_per_minute"] > 0 and 0 < run["p50_ms"] <= run["p95_ms"]
                changed = run["phases"]["content_updates"]
                assert changed["forbidden"] == 0 and changed["misses"] == revoked
                assert changed["retry_wait_s"] >= 2
                assert changed["human_during_backoff"] and changed["progress"] == n - 1
                assert run["http_reader_calls"] == (3 * (groups + 1) if arm == "fyrr" else 0)
                if arm == "fyrr":
                    assert all(p["object_store_requests"] > 0 for p in run["phases"].values())
                else:
                    assert row["comparisons"][arm] == {
                        "tenfold": "miss",
                        "ratio": (4 * pages + 2) / 6,
                    }
                spend = (
                    6 * pages
                    + 2
                    + run["local_ops"]
                    + run["object_store_requests"]
                    + run["http_reader_calls"]
                )
                assert run["cost_per_accepted"] == spend / run["accepted"]


def test_tenfold_requires_measured_work_and_quality(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(SCRIPT.parent))
    compare = runpy.run_path(str(SCRIPT))["compare"]
    baseline = dict(repeated_source=10, quality=True)
    assert compare(dict(repeated_source=0, quality=True), baseline) == {
        "ratio": "unavailable",
        "tenfold": "miss",
    }
    assert compare(dict(repeated_source=1, quality=False), baseline)["tenfold"] == "miss"
    assert compare(dict(repeated_source=1, quality=True), baseline)["tenfold"] == "pass"
