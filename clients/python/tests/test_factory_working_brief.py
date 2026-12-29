"""Replay a client switch against the local writer and reader, without an agent session."""

import json
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from importlib import import_module
from pathlib import Path
from typing import Any

import pytest

from fyrr_client import Client
from fyrr_client.models import UpsertRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_deployment import fresh_namespace

FACTORY = ROOT / "examples/software-factory"
TEST, NOTE, OLD = "a" * 32, "b" * 32, "c" * 32


def entry(text: str, ref: str = TEST, **extra: str) -> dict[str, Any]:
    return {"text": text, "state": "reported", "evidence_refs": [ref], **extra}


@pytest.mark.parametrize("status", ["started", "failed"])
def test_switch_clients(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    monkeypatch.syspath_prepend(str(FACTORY))
    brief = import_module("working_brief")
    store = tmp_path / "outside sandbox"
    store.mkdir(mode=0o700)
    ns = fresh_namespace()
    now = int(time.time())
    branch = brief.Branch(store, ns, "cart", "run", "fix/košík", "ann", 1, now + 600)
    other = replace(branch, branch="alternative", attempt=2, deadline=now + 120)
    both = ["usr:ann", "usr:bob"]
    rows: list[UpsertRow] = [
        {"id": b.assignment(user), "text": "assigned", "readers": ["usr:" + user]}
        for b in (branch, other)
        for user in ("ann", "bob")
    ]
    rows.extend(
        [
            {
                "id": TEST,
                "readers": both,
                "text": "Fix cart rounding. Edited košík. Test fractions. No profile. "
                "Truncate: 0.99 becomes 0. Tax included?",
            },
            {"id": OLD, "text": "Use floats. Fast. Ship floats.", "readers": both},
            {"id": NOTE, "text": "Use cents. Exact. Retest rounding.", "readers": both},
        ]
    )
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        writer.write(ns, {"settings": {"write_api": {"open": False}}, "upserts": rows})
        assert branch.resume(ann, "ann") is None

        def pin(ref: str) -> tuple[str, str, int]:
            page = ann.fetch(ns, {"source_id": "_api", "root_id": ref, "consistency": "strong"})
            record = page["documents"][0]["records"][0]
            return record["record_id"], record["revision"], now + 300

        original = {TEST: pin(TEST), OLD: pin(OLD)}

        scope = dict(tenant=ns, task="cart", run="run", attempt=1)
        job = dict(
            scope,
            branch=branch.branch,
            event_seq=1,
            revision="a" * 40,
            repo="shop",
            check_id="fractions",
            evidence_refs=[TEST],
        )
        sandbox = tmp_path / "sandbox"
        sandbox.mkdir()
        # Claude's runner dies during the check or just after its exit, before any new checkpoint.
        check = """
import time
from pathlib import Path
Path("running").touch()
for _ in range(500):
    if Path("release").exists():
        raise SystemExit(1)
    time.sleep(.02)
"""
        if status == "started":
            check = "import os, signal; os.kill(os.getppid(), signal.SIGKILL)"
        window = 120 if status == "started" else 600
        runner = f"""
import os, signal, sys
from pathlib import Path
sys.path.insert(0, {str(FACTORY)!r})
from recovery import check_event
check_event.run_check([sys.executable, "-c", {check!r}], store=Path({str(store)!r}),
                      principal="ann", job={job!r}, retry_seconds={window})
os.kill(os.getpid(), signal.SIGKILL)
"""
        initial = {
            "goal": entry("Fix cart rounding"),
            "known_changes": entry("Edited košík"),
            "attempted_actions": entry("Test fractions"),
            "decisions": entry("Use floats", OLD, reason="Fast"),
            "dead_ends": entry("Truncate", counterexample="0.99 becomes 0"),
            "missing_evidence": entry("No profile"),
            "open_questions": entry("Tax included?", state="inferred"),
            "next_steps": entry("Ship floats", OLD),
        }
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(branch.checkpoint, ann, 0, "start", 1, initial, original)
            alternate = {"goal": entry("Other branch")}
            second = pool.submit(
                other.checkpoint, ann, 0, "start", 1, alternate, {TEST: original[TEST]}
            )
            assert first.result() == second.result() == 1

        with subprocess.Popen([sys.executable, "-I", "-B", "-c", runner], cwd=sandbox) as p:
            if status == "failed":
                try:
                    for _ in range(250):
                        if (sandbox / "running").exists() or p.poll() is not None:
                            break
                        time.sleep(0.02)
                    pending = branch.resume(ann, "ann")
                finally:
                    (sandbox / "release").touch()
            assert p.wait(timeout=15) == -signal.SIGKILL
        assert all(path.stat().st_mode & 0o777 == 0o600 for path in store.iterdir())
        event = brief.check_event.latest(store, principal="ann", **scope)
        assert event["status"] == status
        codex = initial | {
            "version": 1,
            "verified_outcomes": event,
            "uncommitted_patch_retained": False,
        }
        assert branch.resume(ann, "ann") == codex
        branch.handoff(ann, 1, "bob", now + 240)
        assert branch.resume(bob, "bob", 1) == codex
        if status == "started":
            with monkeypatch.context() as clock:
                clock.setattr(time, "time", lambda: event["expires_at"])
                assert branch.resume(ann, "ann") is None
                assert branch.resume(bob, "bob", 1) is None
        else:
            assert pending["verified_outcomes"]["status"] == "started"
        assert branch.checkpoint(ann, 1, "pickup", 2, {}, original) == 2
        if status == "started":
            # An unpinned result withholds the brief without destroying it.
            def finish(seq: int, ref: str) -> None:
                brief.check_event.run_check(
                    [sys.executable, "-c", "pass"],
                    store=store,
                    principal="ann",
                    job=dict(job, event_seq=seq, evidence_refs=[ref]),
                    retry_seconds=600,
                )

            finish(3, NOTE)
            assert branch.resume(ann, "ann") is None
            with pytest.raises(PermissionError):
                branch.handoff(ann, 2, "bob", now + 60)
            finish(5, TEST)
            resumed = branch.resume(ann, "ann")
            assert resumed["version"] == 2 and resumed["verified_outcomes"]["status"] == "finished"
            return
        assert other.resume(ann, "ann")["goal"] == entry("Other branch")
        assert branch.resume(bob, "ann") is None
        assert branch.resume(bob, "bob", 2) is None
        with pytest.raises(PermissionError):
            branch.handoff(bob, 2, "bob", now + 60)
        branch.handoff(ann, 2, "bob", now + 60)
        pins = {TEST: original[TEST], NOTE: pin(NOTE)}
        correction = {
            "decisions": entry("Use cents", NOTE, reason="Exact"),
            "next_steps": entry("Retest rounding", NOTE),
        }
        assert branch.checkpoint(ann, 2, "fix", 3, correction, pins) == 3
        assert branch.checkpoint(ann, 2, "fix", 3, correction, pins) == 3
        assert branch.checkpoint(ann, 0, "start", 1, initial, original) == 1
        with pytest.raises(ValueError, match="conflicting"):
            branch.checkpoint(ann, 3, "fix", 3, initial, original)
        for version, seq in [(2, 4), (3, 3)]:
            with pytest.raises(ValueError, match="stale_version"):
                branch.checkpoint(ann, version, "late", seq, initial, original)
        for text, state in [("passed", "verified"), ("", "reported"), ("š" * 5000, "reported")]:
            with pytest.raises(ValueError, match=r"invalid entry|too large"):
                branch.checkpoint(ann, 3, "bad", 4, {"goal": entry(text, state=state)}, pins)
        assert branch.resume(bob, "bob", 2) is None
        assert branch.resume(bob, "bob", 3) is None
        branch.handoff(ann, 3, "bob", now + 60)
        assert branch.resume(bob, "bob") is None
        assert other.resume(bob, "bob", 1) is None
        gemini = branch.resume(bob, "bob", 3)
        assert gemini == initial | correction | {
            "version": 3,
            "verified_outcomes": brief.check_event.latest(store, principal="ann", **scope),
            "uncommitted_patch_retained": False,
        }
        assert "floats" not in str(gemini) and OLD not in str(gemini)

        # Native resume fixture retains the client's compacted goal and last action.
        native = tmp_path / "compacted.json"
        native.write_text(json.dumps({k: initial[k] for k in ("goal", "attempted_actions")}))
        wanted = ["Fix cart rounding", "Test fractions", "failed", "Use cents", "Retest rounding"]
        cases: list[tuple[str, Callable[[], object], int]] = [
            ("bare", lambda: brief.check_event.latest(store, principal="ann", **scope), 1),
            ("native", lambda: json.loads(native.read_bytes()), 2),
            ("brief", lambda: replace(branch).resume(ann, "ann"), 5),
        ]
        for label, load, expected in cases:
            start = time.perf_counter()
            prompt = json.dumps(load(), ensure_ascii=False, separators=(",", ":")).encode()
            ms = (time.perf_counter() - start) * 1000
            useful = sum(item.encode() in prompt for item in wanted)
            print(
                label, f"{ms:.3f} ms", len(prompt), "bytes", useful, "useful", 5 - useful, "missed"
            )
            assert useful == expected

        with monkeypatch.context() as clock:
            clock.setattr(time, "time", lambda: now + 60)
            assert branch.resume(bob, "bob", 3) is None
            assert branch.resume(ann, "ann") == gemini
            clock.setattr(time, "time", lambda: now + 120)
            assert replace(other, deadline=now + 600).resume(ann, "ann") is None
            clock.setattr(time, "time", lambda: now + 300)
            assert branch.resume(ann, "ann") is None
        writer.write(ns, {"patches": [{"id": NOTE, "readers": ["usr:ann"]}]})
        assert branch.resume(bob, "bob", 3) is None
        assert branch.resume(ann, "ann") == gemini
        writer.write(ns, {"patches": [{"id": NOTE, "readers": both}]})
        assert branch.resume(bob, "bob", 3) is None
        branch.handoff(ann, 3, "bob", now + 60)
        assert branch.resume(bob, "bob", 3) == gemini
        writer.write(ns, {"upserts": [{"id": NOTE, "text": "Cancelled", "readers": both}]})
        assert branch.resume(ann, "ann") is None
        assert branch.resume(bob, "bob", 3) is None
        writer.write(ns, {"deletes": [TEST]})
        assert other.resume(ann, "ann") is None
