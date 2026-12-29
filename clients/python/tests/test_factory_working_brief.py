"""Replay a client switch against the local writer and reader, without an agent session."""

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from importlib import import_module
from io import StringIO
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import UpsertRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_deployment import fresh_namespace
from .test_factory_refs import context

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
    memory = import_module("task_memory")
    refs = import_module("refs.factory_refs")
    store = tmp_path / "mimo prostředí"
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
            {
                "id": NOTE,
                "text": "Use cents. Exact. Retest rounding." + " č" * 170 + "outside window",
                "readers": both,
            },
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
        for index, row in enumerate(rows[-3:], 1):
            row.update(
                project="shop",
                task_key="cart",
                active=True,
                updated_at=f"2026-01-0{index}T00:00:00Z",
            )
        settings = {
            "write_api": {"open": False},
            "attributes": {"task_key": "string", "active": "bool"},
        }
        writer.write(ns, {"settings": settings, "upserts": rows})
        assert branch.resume(ann, "ann") is None
        task = memory.Job(
            ns, "shop", branch.branch, "a" * 40, "cart", "a1", "ann", now + 600, ("bob",)
        )
        lookup = refs.Scope(ns, task.repo, task.task, task.revision, now - 1, now + 60)
        citations = refs.Handoff(
            lookup, {ns: 3}, assignment={ann: lookup, bob: lookup}.get, live=None
        )
        assert len(citations.read(ann)) == 3
        batch = citations._saved[ns]
        windows = {ref.root: ref for ref in batch.references(ns)}
        plan = import_module("cross_client_recovery").Recovery(
            task, "run", 1, 1, "fractions", ns, (windows[TEST],), dirty=True
        )
        job = plan.check()
        (test_id,) = job["evidence_refs"]
        sources = {test_id: plan.sources[0], OLD: windows[OLD], NOTE: windows[NOTE]}
        branch = replace(branch, sources=sources)
        readers = {"ann": ann, "bob": bob}
        private = tmp_path / "policy"
        private.mkdir(mode=0o700)
        policy = memory.TaskMemory(
            writer,
            "task-memory-" + uuid4().hex[:12],
            "usr:admin",
            private / "db",
            lambda j: j == task,
            lambda j, actor, ref: actor in readers and (ref == j.repo or ref in sources),
        )
        policy.setup()
        assert plan.approve(policy)
        inbox: list[str] = []
        delivery = import_module("handoff").Handoff(
            policy, None, lambda *_: False, {"bob": inbox.append}.__getitem__
        )

        def pickup(actor: str, message: tuple[str, int, int] | None = None) -> Any:
            return branch.pickup(
                plan, delivery, readers, actor, current_patch=None, message=message
            )

        def pin(ref: str) -> tuple[str, str, int]:
            return (
                sources[ref].record,
                sources[ref].revision,
                now + (600 if ref == test_id else 300),
            )

        scope = dict(tenant=ns, task="cart", run="run", attempt=1)
        original = {test_id: pin(test_id), OLD: pin(OLD)}
        assert pickup("ann") is None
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
Path("uncommitted").write_text("private patch")
check_event.run_check([sys.executable, "-c", {check!r}], store=Path({str(store)!r}),
                      principal="ann", job={job!r}, retry_seconds={window})
os.kill(os.getpid(), signal.SIGKILL)
"""
        initial = {
            "goal": entry("Fix cart rounding", test_id),
            "known_changes": entry("Edited košík", test_id),
            "attempted_actions": entry("Test fractions", test_id),
            "decisions": entry("Use floats", OLD, reason="Fast"),
            "dead_ends": entry("Truncate", test_id, counterexample="0.99 becomes 0"),
            "missing_evidence": entry("No profile", test_id),
            "open_questions": entry("Tax included?", test_id, state="inferred"),
            "next_steps": entry("Ship floats", OLD),
        }
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(branch.checkpoint, ann, 0, "start", 1, initial, original)
            alternate = {"goal": entry("Other branch")}
            second = pool.submit(
                other.checkpoint, ann, 0, "start", 1, alternate, {TEST: original[test_id]}
            )
            assert first.result() == second.result() == 1

        with subprocess.Popen([sys.executable, "-I", "-B", "-c", runner], cwd=sandbox) as p:
            if status == "failed":
                try:
                    for _ in range(250):
                        if (sandbox / "running").exists() or p.poll() is not None:
                            break
                        time.sleep(0.02)
                    pending = pickup("ann")
                finally:
                    (sandbox / "release").touch()
            assert p.wait(timeout=15) == -signal.SIGKILL
        shutil.rmtree(sandbox)
        recovered = pickup("ann")
        assert recovered["status"] == status and recovered["brief"]["version"] == 1
        assert recovered["missing_patch"] is True and recovered["patch_id"] is None
        assert recovered["next_action"] == "restore_patch_then_rerun"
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
            assert pending["status"] == "started" and pending["brief"]["version"] == 1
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
            finish(5, test_id)
            resumed = branch.resume(ann, "ann")
            assert resumed["version"] == 2 and resumed["verified_outcomes"]["status"] == "finished"
            return
        assert other.resume(ann, "ann")["goal"] == entry("Other branch")
        assert branch.resume(bob, "ann") is None
        assert branch.resume(bob, "bob", 2) is None
        with pytest.raises(PermissionError):
            branch.handoff(bob, 2, "bob", now + 60)
        branch.handoff(ann, 2, "bob", now + 60)
        pins = {test_id: original[test_id], NOTE: pin(NOTE)}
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
                branch.checkpoint(
                    ann, 3, "bad", 4, {"goal": entry(text, test_id, state=state)}, pins
                )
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

        # Send only the address. A replacement edit invalidates the first wakeup
        # even while version 3 of the brief remains live.
        key = uuid4().hex
        address = {"text": f"{branch.key}/3", "reason": "pickup"}
        send = StringIO(json.dumps(dict(address, evidence_refs=list(pins))))
        assert delivery.run(task, "ann", key, ["send", "bob"], send)["status"] == "pending"
        assert inbox == [key]
        first_message = (inbox.pop(), 1, 3)
        assert pickup("bob", first_message)["brief"]["version"] == 3
        edit = StringIO(json.dumps(dict(address, reason="after compaction")))
        assert delivery.run(task, "ann", key, ["replace", "1"], edit)["version"] == 2
        message = (inbox.pop(), 2, 3)

        def bare() -> Any:
            return plan.resume(store, policy, readers, "bob", current_patch=None)

        fallback = bare()
        assert fallback and pickup("bob") == pickup("bob", first_message) == fallback
        assert pickup("bob", (key, 2, 2)) == fallback
        assert (
            other.pickup(plan, delivery, readers, "bob", current_patch=None, message=message)
            is None
        )

        def resume() -> Any:
            return pickup("bob", message)

        delivered = resume()
        assert delivered["brief"]["version"] == 3
        assert delivered == fallback | {"brief": delivered["brief"]}
        assert "floats" not in str(delivered) and "Other branch" not in str(delivered)
        tokens = [*delivered["evidence_refs"], *delivered["brief"]["decisions"]["evidence_refs"]]
        assert all(token.startswith("v1.") for token in tokens)
        assert tokens == [batch.tokens[2], batch.tokens[0]]
        (excerpt,) = citations.read(bob, evidence_ref=tokens[1])
        assert excerpt == rows[-1]["text"][:320] and "outside window" not in excerpt

        full = shutil.which("fyrr")
        assert full
        reader = Path(os.getenv("FYRR_READER_BIN", Path(full).parent.parent / "reader/fyrr"))
        binaries = (
            [Path(full), reader]
            if reader.exists() or "FYRR_READER_BIN" in os.environ
            else [Path(full)]
        )

        def replay(identity: str, expected: list[str]) -> None:
            for binary in binaries:
                items = context(binary, deployment.reader_url, ns, identity, evidence_refs=tokens)
                assert [item["status"] for item in items] == expected
                for item, ref in zip(items, pins, strict=True):
                    if item["status"] == "ok":
                        assert item["text"] == next(
                            r["text"] for r in rows if r["id"] == sources[ref].root
                        )
                        assert item["revision"] == sources[ref].revision
                    else:
                        assert set(item) == {"status"}

        for identity in (deployment.read_key, deployment.bob_key):
            replay(identity, ["ok", "ok"])

        # Keep reversible locations and source documents in the trusted runner.
        def project(value: Any) -> Any:
            if isinstance(value, dict):
                return {
                    k: project(v) for k, v in value.items() if k not in ("evidence_refs", "source")
                }
            return value

        def serialize(state: Any) -> bytes:
            return json.dumps(project(state), ensure_ascii=False, separators=(",", ":")).encode()

        sandbox.mkdir()

        def worker(state: Any) -> str:
            consume = """
import json, sys
state = json.load(sys.stdin)
if state is None:
    print("job")
else:
    decision = state.get("brief", {}).get("decisions", {}).get("text", "-")
    print(state["status"], decision, state["next_action"])
"""
            result = subprocess.run(
                [sys.executable, "-I", "-B", "-c", consume],
                cwd=sandbox,
                env={},
                input=serialize(state),
                capture_output=True,
                check=True,
                timeout=10,
            )
            return result.stdout.decode().strip()

        assert worker(delivered) == "failed Use cents restore_patch_then_rerun"
        assert delivered["brief"]["open_questions"]["state"] == "inferred"
        assert delivered["brief"]["decisions"]["state"] == "reported"

        def check_only() -> None:
            state = resume()
            assert state == fallback
            assert worker(state) == "failed - restore_patch_then_rerun"

        # Native resume fixture retains the client's compacted goal and last action.
        native = tmp_path / "compacted.json"
        native.write_text(json.dumps({k: initial[k] for k in ("goal", "attempted_actions")}))
        wanted = {
            "goal": "Fix cart rounding",
            "change": "Edited košík",
            "attempt": "Test fractions",
            "result": "failed",
            "decision": "Use cents",
            "reason": "Exact",
            "dead_end": "Truncate",
            "counterexample": "0.99 becomes 0",
            "gap": "No profile",
            "question": "Tax included?",
            "proposal": "Retest rounding",
            "action": "restore_patch_then_rerun",
        }
        cases: list[tuple[str, Callable[[], Any], set[str]]] = [
            ("bare_check", bare, {"result", "action"}),
            (
                "native_resume (synthetic)",
                lambda: json.loads(native.read_bytes()),
                {"goal", "attempt"},
            ),
            ("working_brief", resume, set(wanted)),
        ]
        for label, load, expected in cases:
            start = time.perf_counter()
            prompt = serialize(load())
            ms = (time.perf_counter() - start) * 1000
            useful = {
                name
                for name, value in wanted.items()
                if json.dumps(value, ensure_ascii=False).encode() in prompt
            }
            missed = sorted(wanted.keys() - useful)
            print(
                f"{label} {ms:.3f} ms {len(prompt)} UTF-8 bytes "
                f"{len(useful)} useful {len(missed)} missed {missed}"
            )
            assert useful == expected

        # A missing checkpoint leaves the approved check intact.
        missing = branch.path.rename(tmp_path / "missing")
        check_only()
        missing.rename(branch.path)
        with monkeypatch.context() as clock:
            clock.setattr(time, "time", lambda: now + 60)
            clock.setattr(refs, "time", time.time)
            assert citations.read(bob, evidence_ref=tokens[1]) == ()
            check_only()
            assert branch.resume(bob, "bob", 3) is None
            assert branch.resume(ann, "ann") == gemini
            clock.setattr(time, "time", lambda: now + 120)
            assert replace(other, deadline=now + 600).resume(ann, "ann") is None
            clock.setattr(time, "time", lambda: now + 300)
            check_only()
            assert branch.resume(ann, "ann") is None
        writer.write(ns, {"patches": [{"id": NOTE, "readers": ["usr:ann"]}]})
        check_only()
        assert citations.read(bob, evidence_ref=tokens[1]) == ()
        replay(deployment.bob_key, ["ok", "unavailable"])
        replay(deployment.read_key, ["ok", "ok"])
        assert branch.resume(bob, "bob", 3) is None
        assert branch.resume(ann, "ann") == gemini
        writer.write(ns, {"patches": [{"id": NOTE, "readers": both}]})
        assert branch.resume(bob, "bob", 3) is None
        branch.handoff(ann, 3, "bob", now + 60)
        assert branch.resume(bob, "bob", 3) == gemini
        writer.write(ns, {"upserts": [{"id": NOTE, "text": "Cancelled", "readers": both}]})
        assert branch.resume(ann, "ann") is None
        assert branch.resume(bob, "bob", 3) is None
        check_only()
        replay(deployment.bob_key, ["ok", "changed"])
        writer.write(ns, {"deletes": [TEST]})
        assert worker(resume()) == "job"
        replay(deployment.bob_key, ["unavailable", "changed"])
        assert other.resume(ann, "ann") is None
