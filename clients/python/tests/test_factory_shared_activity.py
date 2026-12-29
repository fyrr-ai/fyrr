"""Replay two worktrees through the runner and a private local fyrr."""

import importlib
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client

from .conftest import ROOT, WRITE_TIMEOUT, Deployment


def test_shared_activity(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    activity = importlib.import_module("shared_activity")
    memory = importlib.import_module("task_memory")
    checks = tmp_path / "checks"
    checks.mkdir(mode=0o700)
    path, symbol, source = "košík v2.py", "cart.total", "a" * 32

    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=tmp_path, text=True).strip()

    git("init", "-b", "fix")
    (tmp_path / path).write_text("total = 1")
    git("add", path)
    git("-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-m", "base")
    git("worktree", "add", "-b", "review", "other")
    revision = git("rev-parse", "HEAD")
    (tmp_path / "other" / path).write_text("total = 2")
    now = int(time.time())
    job = memory.Job("team", "shop", "fix", revision, "cart", "a1", "ann", now + 600, ("bob",))
    work = replace(job, task="tax", branch="review", assignment="b1", author="bob")
    namespace, rights = "task-memory-" + uuid4().hex[:12], "sources-" + uuid4().hex[:12]
    writes: list[bytes] = []
    offline = False

    class Observe(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if offline:
                raise httpx.ConnectError("reader offline")
            if namespace in request.url.path and request.url.path.endswith("/documents"):
                writes.append(request.content)
            return super().handle_request(request)

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            transport=Observe(),
        ) as admin,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        both = ["usr:ann", "usr:bob"]
        admin.write(
            rights,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": ref, "readers": both, "text": "source"}
                    for ref in (job.repo, job.task, path, symbol, source, "reply", "PROJ:123")
                ],
            },
        )

        def can_read(context: object, actor: str, ref: str) -> bool:
            client = {"ann": ann, "bob": bob}[actor]
            return bool(
                client.fetch(
                    rights,
                    {
                        "source_id": "_api",
                        "root_id": ref,
                        "consistency": "strong",
                    },
                )["documents"]
            )

        with subprocess.Popen(
            [sys.executable, "-c", "import sys; sys.stdin.read()"],
            cwd=tmp_path,
            stdin=subprocess.PIPE,
        ) as worker:
            assignments = {job.assignment: job, work.assignment: work}

            def current(candidate: Any) -> bool:
                if worker.poll() is not None:
                    raise ConnectionError
                return bool(assignments.get(candidate.assignment) == candidate)

            store = memory.TaskMemory(
                admin, namespace, "usr:admin", tmp_path / "state", current, can_read, lambda: now
            )
            store.setup()
            writes.clear()
            disabled = activity.Activity(store, checks, job)
            runner = replace(disabled, enabled=True)
            status = dict(
                role="planner",
                paths=(path,),
                symbol_refs=(symbol,),
                next_known_step="Review",
                blocking_question="Která měna?",
            )
            unknown = {"status": "unknown", "advisory_only": True}

            def hint() -> Any:
                return runner.hint("bob", work, paths=(path,), symbol_refs=(symbol,))

            try:
                for off in (disabled, replace(disabled, enabled=1)):
                    assert not off.publish(1, now, **status)
                for bad in ("", "x" * 50000, "prompt-canary", "diff\nlog", "Bearer credential"):
                    assert not runner.publish(1, now, **(status | {"role": bad}))
                assert not writes
                assert runner.publish(1, now, **status)
                assert not runner.publish(1, now, **status)
                now += 1
                assert not runner.publish(3, now, **status)
                runner = replace(runner, memory=replace(store))
                cleared = status | {"blocking_question": None}
                assert not runner.publish(2, now, **cleared)
                assert not runner.publish(3, now, **cleared)
                assert len(writes) == 1
                first = hint()
                assert first["advisory_only"] and first["pending_answer"]
                assert first["blocking_question"] == "Která měna?"
                assert first["worker"] == "ann" and first["age_seconds"] == 1
                assert first["shared_paths"] == [path] and first["separate_branches"]
                assert first["possible_symbol_conflicts"] == [symbol]
                assert first["status"] == "active" and first["last_verified_check"] == "unknown"
                checks.rmdir()
                assert hint() == first
                checks.mkdir(mode=0o700)
                checks.chmod(0o755)
                assert hint() == first
                checks.chmod(0o700)
                assert runner.hint("bob", work) == unknown
                assert runner.hint("bob", replace(work, task="cart")) == first | {
                    "shared_paths": [],
                    "possible_symbol_conflicts": [],
                }
                assert not bob.query(namespace, {"query": "planner", "consistency": "strong"})[
                    "hits"
                ]
                for ref in (job.task, path, symbol):
                    admin.write(rights, {"patches": [{"id": ref, "readers": ["usr:ann"]}]})
                    assert hint() == unknown
                    assert not runner.answer(
                        "bob", "reply", "EUR", version=1, event_seq=4, event_ts=now
                    )
                    admin.write(rights, {"patches": [{"id": ref, "readers": both}]})
                assert runner.answer("bob", "reply", "EUR", version=1, event_seq=4, event_ts=now)
                assert not runner.answer(
                    "bob", "reply", "USD", version=1, event_seq=5, event_ts=now
                )
                assert runner.answer("bob", "reply", "Kč", version=2, event_seq=5, event_ts=now)
                assert hint()["answer"] == {"author": "bob", "source": "reply", "text": "Kč"}
                assert not hint()["pending_answer"]
                assert not runner.publish(3, now, **(status | {"role": "editor"}))
                check = dict(
                    tenant=job.tenant,
                    task=job.task,
                    run=job.assignment,
                    attempt=1,
                    repo=job.repo,
                    branch=job.branch,
                    revision=revision,
                    check_id="cart",
                    evidence_refs=[source],
                    event_seq=1,
                )
                activity.check_event.run_check(
                    [sys.executable, "-c", "pass"],
                    store=checks,
                    principal="ann",
                    job=check,
                    retry_seconds=300,
                )
                now = max(now, int(time.time()))
                verified = hint()["last_verified_check"]
                assert verified["status"] == "finished" and verified["author"] == "ann"
                assert verified["revision"] == revision and verified["expires_at"] > now
                admin.write(rights, {"patches": [{"id": source, "readers": ["usr:ann"]}]})
                assert hint()["last_verified_check"] == "unknown"
                admin.write(rights, {"patches": [{"id": source, "readers": both}]})
                now = verified["expires_at"]
                assert hint()["last_verified_check"] == "unknown"
                (result,) = checks.iterdir()
                result.write_text("{")
                assert hint()["last_verified_check"] == "unknown"
                admin.write(rights, {"patches": [{"id": "reply", "readers": ["usr:ann"]}]})
                assert hint() == unknown
                admin.write(rights, {"patches": [{"id": "reply", "readers": both}]})
                assert assignments == {"a1": job, "b1": work}
                offline = True
                assert hint() == unknown
                offline = False
                for reason in ("opt-out", "cancel", "reassign", "expire"):
                    if reason == "opt-out":
                        runner.withdraw()
                    elif reason == "cancel":
                        del assignments[job.assignment]
                    elif reason == "reassign":
                        assignments[job.assignment] = work
                    else:
                        now = job.expires_at
                    assert hint() == unknown
                    assignments[job.assignment] = job
                    if reason == "expire":
                        now -= 1
                    assert not runner.publish(6, now, **(status | {"role": "editor"}))
                    assert not runner.answer(
                        "bob", "reply", "USD", version=3, event_seq=7, event_ts=now
                    )
                    job = replace(job, assignment=uuid4().hex, expires_at=now + 600)
                    assignments[job.assignment] = job
                    runner = replace(runner, job=job)
                    assert runner.publish(1, now, **status)
                job = replace(job, assignment="a2", task="PROJ:123")
                assignments[job.assignment] = job
                runner = replace(runner, job=job)
                assert runner.publish(1, now, **status)
                active = hint()
                assert active["status"] == "active" and active["last_verified_check"] == "unknown"

                # Let event 2 commit just before event 3 enters its save transaction.
                with monkeypatch.context() as patch:

                    def interleave(self: Any, *args: Any, **kwargs: Any) -> Any:
                        patch.undo()
                        assert runner.publish(2, now, **cleared)
                        return self._save(*args, **kwargs)

                    patch.setattr(activity.Activity, "_save", interleave)
                    accepted = runner.publish(3, now, **status)
                retry = runner.publish(3, now, **status)
                latest = hint()
                assert (accepted, retry, latest["pending_answer"]) == (True, False, True)
                assert latest["version"] == 3
            finally:
                worker.terminate()
                worker.wait(timeout=10)
            assert hint() == unknown
