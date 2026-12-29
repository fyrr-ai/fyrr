"""Check reference selection and load accounting on live loopback readers."""

import json
import runpy
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path

import pytest

from .conftest import ROOT

SCRIPT = ROOT / "examples/software-factory/fleet_startup/replay.py"


def test_factory_fleet_startup() -> None:
    raw = subprocess.check_output([sys.executable, str(SCRIPT)], cwd=ROOT, timeout=180, text=True)
    assert not any(
        token in raw for token in ("Verdict", "team0", "load0", "grp:", "fyrr_key_", "v1.")
    )
    report = json.loads(raw)
    for mode in ("identical", "mixed"):
        results = report[mode]
        assert [row["workers"] for row in results["rows"]] == [1, 5, 30]
        for row in results["rows"]:
            n = row["workers"]
            groups = min(n, 5) if mode == "mixed" else 1
            keys = groups + 1  # The human always has a separate key.
            revoked = n // groups
            fresh, reuse = row["arms"]["fresh"], row["arms"]["reuse"]
            assert fresh["references"]["original_search"] == 3 * keys
            assert fresh["http_reader_calls"] == 3 * keys
            assert reuse["phases"]["cold_import"]["references"] == {"original_search": keys}
            assert reuse["phases"]["idle_sync"]["references"] == {
                "revalidation": keys,
                "reuse": keys,
            }
            assert reuse["phases"]["content_updates"]["references"] == {
                "revalidation": keys,
                "rejection": keys,
                "fallback": keys,
                "refresh": keys,
            }
            assert reuse["http_reader_calls"] == 4 * keys
            for run in (fresh, reuse):
                assert run["rest"] == dict(
                    cold_import=1, idle_sync=1, permission_checks=3, content_updates=1
                )
                assert run["ci"] == {"checks": 1, "retries": 1}
                assert run["quality"] and run["accepted"] == 6 * n - revoked
                assert run["correct_per_minute"] > 0 and 0 < run["p50_ms"] <= run["p95_ms"]
                assert all(p["object_store_requests"] > 0 for p in run["phases"].values())
                changed = run["phases"]["content_updates"]
                assert changed["forbidden"] == 0 and changed["misses"] == revoked
                assert changed["retry_wait_s"] >= 2
                assert changed["human_during_backoff"] and changed["progress"] == n - 1
                spend = 8 + run["http_reader_calls"] + run["object_store_requests"]
                assert run["cost_per_accepted"] == spend / run["accepted"]
            for arm in ("fresh", "export", "native"):
                pages = keys if arm == "native" else 1
                assert row["comparisons"][arm] == {"tenfold": "miss", "ratio": (4 * pages + 2) / 6}


def test_reader_refusal_stops_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(SCRIPT.parent.parent))
    fleet = runpy.run_path(str(SCRIPT))
    with ExitStack() as stack:
        local = fleet["Deployment"](tmp_path, stack)
        local.settings = local.settings.replace(
            "user_requests_per_minute = 120", "user_requests_per_minute = 1"
        )
        with pytest.raises(ValueError, match="admission limits"):
            fleet["Search"]("reuse", [0] * 32, local)
        source = fleet["Search"]("reuse", [0, 1], local).source
        local.publish(source.sync("cold_import"), source.grants)
        first, second = (fleet["Lookup"](local, i) for i in (0, 1))
        assert len(first.read(source.grants[0], True)[0]) == 2
        with pytest.raises(RuntimeError, match="reader admission refused"):
            first.read(source.grants[0], True)
        assert first.meter.calls == 2
        assert len(second.read(source.grants[1], True)[0]) == 2
