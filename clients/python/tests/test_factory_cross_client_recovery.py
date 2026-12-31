"""Synthetic client processes, real check acknowledgements and two reader identities."""

import json
import shutil
import signal
import subprocess
import sys
from dataclasses import replace
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
from typing import Any
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_factory_refs import context

FACTORY = ROOT / "examples/software-factory"
CART_CHECK = "import os; print('private-log'); raise SystemExit(int(os.getenv('FLAKE', '0')))"
PAIRS = [
    ("claude", "codex"),
    ("codex", "gemini"),
    ("gemini", "claude"),
]


def run_worker(
    directory: Path,
    sender: str,
    store: Path,
    job: dict[str, Any],
    stop: str,
    *,
    check: str = CART_CHECK,
    expected: int = 1,
) -> None:
    if stop == "before":
        check = "import os, signal; os.kill(os.getppid(), signal.SIGKILL)"
    launch = f"""
import os, signal, sys
from pathlib import Path
sys.path.insert(0, {str(FACTORY)!r})
from recovery.check_event import run_check
Path("uncommitted").write_text("private-diff")
code = run_check([sys.executable, "-I", "-c", {check!r}], store=Path({str(store)!r}),
                 principal="ann", job={job!r}, retry_seconds=600)
assert code == {expected}
if {stop == "after"}:
    os.kill(os.getpid(), signal.SIGKILL)
"""
    with TemporaryDirectory(dir=directory, prefix=sender) as sandbox:
        stopped = subprocess.run(
            [sys.executable, "-I", "-B", "-c", launch],
            cwd=sandbox,
            env={"HOME": sandbox, "FLAKE": "1"},
            capture_output=True,
            timeout=10,
        )
        assert stopped.returncode == (0 if stop == "normal" else -signal.SIGKILL)
        assert not stopped.stdout and not stopped.stderr


def restart(directory: Path, receiver: str, result: object) -> str:
    # A clean process receives only the projected fields on stdin.
    consume = f"""
import json, subprocess, sys
from pathlib import Path
assert not list(Path.cwd().iterdir())
state = json.load(sys.stdin)
if state is None:
    print("withheld")
else:
    assert state["check_id"] == "cart"
    if state["next_action"].startswith(("retry_", "rerun_")):
        subprocess.run([sys.executable, "-c", {CART_CHECK!r}], check=True, capture_output=True)
    print(state["check_id"], state["next_action"])
"""
    with TemporaryDirectory(dir=directory, prefix=receiver) as sandbox:
        return subprocess.run(
            [sys.executable, "-I", "-B", "-c", consume],
            cwd=sandbox,
            env={"HOME": sandbox},
            input=json.dumps(result),
            text=True,
            capture_output=True,
            timeout=10,
            check=True,
        ).stdout.strip()


@pytest.mark.parametrize(("sender", "receiver"), PAIRS)
def test_cross_client_recovery(
    deployment: Deployment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sender: str,
    receiver: str,
) -> None:
    monkeypatch.syspath_prepend(str(FACTORY))
    recovery = import_module("cross_client_recovery")
    refs = import_module("refs.factory_refs")
    memory = import_module("task_memory")
    full = shutil.which("fyrr")
    assert full
    binaries = {"full": Path(full)}
    if Path(full).parent.name == "full":
        binaries["reader"] = Path(full).parent.parent / "reader/fyrr"
    namespace = "jobs-" + uuid4().hex[:12]
    store = tmp_path / "check events"
    store.mkdir(mode=0o700)
    now = int(time())
    job = memory.Job("team", "shop", "fix/čaj", "a" * 40, "cart", "a1", "ann", now + 600, ("bob",))
    active = job
    grants: set[str] = {job.repo}
    offline = False

    def can_read(context: object, actor: str, ref: str) -> bool:
        if offline:
            raise TimeoutError
        return actor == "ann" or (actor == "bob" and ref in grants)

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key, max_retries=0) as bob,
        Client("http://127.0.0.1:0", api_key="offline", max_retries=0) as down,
    ):
        readers = {"ann": ann, "bob": bob}
        policy = memory.TaskMemory(
            writer,
            "task-memory-" + uuid4().hex[:12],
            "usr:admin",
            tmp_path / "scope",
            lambda context: context == active,
            can_read,
            lambda: now,
        )
        policy.setup()
        rows: list[WriteRow] = [
            {
                "id": name,
                "text": "Čaj 📦 " + name,
                "project": job.repo,
                "readers": ["usr:ann"] if index == 1 else ["usr:ann", "usr:bob"],
                "task_key": job.task,
                "active": True,
                "updated_at": f"2026-01-0{index}T00:00:00Z",
            }
            for index, name in enumerate(("private-context", "dependency", "cart-test"), 1)
        ]
        writer.write(
            namespace,
            {
                "settings": {
                    "write_api": {"open": False},
                    "attributes": {"task_key": "string", "active": "bool"},
                },
                "upserts": rows,
            },
        )
        scope = refs.Scope(job.tenant, job.repo, job.task, job.revision, now - 1, job.expires_at)
        lookup = refs.Handoff(scope, {namespace: 3}, assignment=lambda _: scope, live=None)
        assert len(lookup.read(ann)) == 3
        batch = lookup._saved[namespace]
        original = batch.references(namespace)
        shared = original[:2]
        source = shared[0].document()
        assert source["root_id"] == "cart-test"
        assert source["window"]["start"] == 0
        assert source["window"]["end"] == len(rows[2]["text"])
        patch = "b" * 40

        def resume(plan: Any, current: str | None = patch, changed: bool = False) -> Any:
            return plan.resume(
                store, policy, readers, "bob", current_patch=current, dependencies_changed=changed
            )

        def prepare(attempt: int, batch: Any, *, stop: str = "after", approved: bool = True) -> Any:
            plan = recovery.Recovery(job, "run", attempt, 1, "cart", namespace, batch, patch)
            if approved:
                assert plan.approve(policy)
            grants.update(plan.check()["evidence_refs"])
            run_worker(tmp_path, sender, store, plan.check(), stop)
            return plan

        def replay(state: dict[str, Any], scenario: str) -> None:
            # The trusted runner opens the replacement's citations with the replacement's key.
            tokens = state["evidence_refs"]
            for build, binary in binaries.items():
                items = context(
                    binary,
                    deployment.reader_url,
                    state["source"]["namespace"],
                    deployment.bob_key,
                    evidence_refs=tokens,
                )
                for item, ref in zip(items, shared, strict=True):
                    assert item["status"] == "ok"
                    assert item["record_id"] == ref.record
                    assert item["revision"] == ref.revision
                    assert item["text"] == "Čaj 📦 " + ref.root
                print(
                    f"synthetic/v1 {sender} -> {receiver}: {scenario} {state['next_action']}, "
                    f"local {build}/fyrr context read: {len(items)} ok"
                )

        # The last window is visible only to the sender.
        assert resume(prepare(4, original)) is None
        for attempt, stop in ((1, "before"), (2, "after"), (9, "normal")):
            before = stop == "before"
            plan = prepare(attempt, shared, stop=stop)
            state = resume(plan, None if before else patch)
            action = "restore_patch_then_rerun" if before else "retry_failed_check"
            replay(state, "ordinary retry" if stop == "normal" else f"SIGKILL {stop} result")
            assert state == {
                "check_id": "cart",
                "status": "started" if before else "failed",
                "last_verified_stage": "check_started" if before else "check_exited",
                "revision": job.revision,
                "patch_id": patch,
                "uncertainty": "result_unconfirmed" if before else "cause_unknown",
                "lost_result": before,
                "missing_patch": before,
                "source": {"namespace": namespace, "document": source},
                "evidence_refs": list(batch.tokens[:2]),
                "next_action": action,
            }
            assert restart(tmp_path, receiver, state) == f"cart {action}"
            assert bob.fetch(
                namespace, {"documents": [state["source"]["document"]], "consistency": "strong"}
            )["documents"]

        # A batch fetch accepts each document once, even at different offsets.
        for duplicate in (shared[0], shared[0]._replace(start=1)):
            invalid = replace(plan, sources=(shared[0], duplicate))
            with pytest.raises(ValueError, match="duplicate document"):
                invalid.approve(policy)

        withdrawn = prepare(6, shared)
        withdraw = {"op": "withdraw", "id": withdrawn.approval_id, "version": 1}
        assert policy.run(job, "ann", withdraw)["status"] == "withdrawn"
        assert resume(withdrawn) is None

        assert resume(plan, None)["missing_patch"] is True
        for retry, action in (
            (resume(plan, "c" * 40), "rerun_amended_patch"),
            (resume(plan, changed=True), "rerun_changed_dependencies"),
        ):
            assert retry == state | {"next_action": action}
            assert restart(tmp_path, receiver, retry) == f"cart {action}"
            print(f"synthetic/v1 {sender} -> {receiver}: {action}")
        assert resume(replace(plan, event_seq=3)) is None
        assert resume(replace(plan, job=replace(job, branch="other"))) is None
        assert resume(replace(plan, job=replace(job, revision="d" * 40))) is None
        assert resume(replace(plan, job=replace(job, readers=()))) is None

        readers["bob"] = down
        assert restart(tmp_path, receiver, resume(plan)) == "withheld"
        readers["bob"] = bob
        for ref in (job.repo, *plan.check()["evidence_refs"]):
            grants.remove(ref)
            assert restart(tmp_path, receiver, resume(plan)) == "withheld"
            grants.add(ref)
        offline = True
        assert restart(tmp_path, receiver, resume(plan)) == "withheld"
        print(f"synthetic/v1 {sender} -> {receiver}: provider unavailable, withheld")
        offline = False
        recovered = resume(plan)
        assert recovered == state
        replay(recovered, "provider restored")
        assert restart(tmp_path, receiver, recovered) == "cart retry_failed_check"

        active = replace(job, assignment="a2")
        assert resume(plan) is None
        active = job
        assert resume(plan) is None
        plan = prepare(5, shared)
        now = job.expires_at
        assert resume(plan) is None
        now -= 600
        assert resume(plan) is None
        unsaved = replace(plan, attempt=8, patch_id=None, dirty=True)
        assert unsaved.approve(policy)
        grants.update(unsaved.check()["evidence_refs"])
        run_worker(tmp_path, sender, store, unsaved.check(), "before")
        assert resume(unsaved, None)["missing_patch"] is True
        amended = resume(unsaved, "c" * 40)
        assert amended["missing_patch"] is True
        assert amended["patch_id"] is None
        assert amended["next_action"] == "rerun_amended_patch"
        control = prepare(3, shared, approved=False)
        assert restart(tmp_path, receiver, resume(control)) == "withheld"
        plan = prepare(7, shared)
        assert resume(plan) == state
        writer.write(namespace, {"patches": [{"id": "dependency", "readers": ["usr:ann"]}]})
        assert resume(plan) is None
        writer.write(namespace, {"upserts": [{**rows[1], "text": "replacement"}]})
        assert resume(plan) is None
        writer.write(namespace, {"deletes": ["dependency"]})
        assert resume(plan) is None
