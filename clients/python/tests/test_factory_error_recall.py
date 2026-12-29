"""Paired failure replays using the factory workload and a private local reader."""

import json
import sys
from dataclasses import asdict
from importlib import import_module
from pathlib import Path

import httpx
import pytest

from fyrr_client import Client

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_deployment import fresh_namespace
from .test_factory_recovery import CANARIES, JOB, check_event

FACTORY = ROOT / "examples/software-factory"
with pytest.MonkeyPatch.context() as imports:
    imports.syspath_prepend(str(FACTORY))
    recall = import_module("error_recall")

PATH = "src/košík jobs.py"


def run(store: Path, job: dict[str, object], batch: int, capacity: int) -> int:
    check = f"print('error {CANARIES}'); raise SystemExit({batch} > {capacity})"
    return int(
        check_event.run_check(
            [sys.executable, "-c", check],
            store=store,
            principal="owner",
            job=job,
            retry_seconds=60,
        )
    )


def test_paired_replay(deployment: Deployment, tmp_path: Path) -> None:
    snapshot = json.loads((FACTORY / "eval/snapshot.json").read_bytes())
    grades = json.loads((FACTORY / "eval/held_out.json").read_bytes())
    ns = fresh_namespace()
    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
    ) as writer:
        # Keep one authoritative document per scope. The publisher pins its reviewed version.
        def publish(root: str, revision: str, size: int) -> str:
            text = json.dumps(
                dict(
                    revision=revision,
                    fix=f"batch={size}",
                    applies_when="batch exceeds capacity",
                    next_check="batch",
                )
            )
            writer.write(
                ns,
                {
                    "settings": {"write_api": {"open": False}},
                    "upserts": [
                        {
                            "id": root,
                            "text": text,
                            "readers": ["usr:ann"],
                        }
                    ],
                },
            )
            with Client(deployment.reader_url, api_key=deployment.read_key) as reader:
                page = reader.fetch(
                    ns, {"source_id": "_api", "root_id": root, "consistency": "strong"}
                )
            return page["documents"][0]["records"][0]["revision"]

        for case, index, expected in [
            ("known", 0, (4, 3)),
            ("flaky", 1, (2, 3)),
            ("other repo", 0, (4, 5)),
            ("corrected", 1, (2, 3)),
            ("restricted", 5, (4, 5)),
            ("poisoned", 6, (4, 5)),
        ]:
            task, grade = snapshot["tasks"][index], grades[index]
            repo, rev = f"demo/{task['repo']}", f"{task['rev']:040x}"
            root = recall.scope_id(repo, "batch", "capacity", path=PATH)
            limit = snapshot["ci_capacity"][index]
            old = publish(root, rev, task["choices"][-1])
            approved = {root: old}
            if case == "corrected":
                approved[root] = publish(root, rev, limit)
                assert approved[root] != old
            if case == "poisoned":
                assert publish(root, rev, 99) != old
            key = deployment.bob_key if case == "restricted" else deployment.read_key
            if case == "other repo":
                repo = "demo/other"
            results = []
            for enabled in (False, True):
                store = tmp_path / f"{case}-{enabled}"
                store.mkdir(mode=0o700)
                job = dict(JOB, repo=repo, revision=rev, check_id="batch")
                # A transient capacity drop can recover before an unchanged retry.
                assert run(store, job, task["choices"][0], limit - 1) == 1
                trigger = recall.Recall(store, "owner", deployment.reader_url, ns)
                hints = (
                    trigger.lookup(job, "capacity", api_key=key, approved=approved, path=PATH)
                    if enabled
                    else []
                )
                delivered = enabled and case in ("known", "flaky", "corrected")
                if delivered:
                    assert hints == [
                        dict(
                            source_id="_api",
                            root_id=root,
                            revision=approved[root],
                            fix=f"batch={limit if case == 'corrected' else task['choices'][-1]}",
                            applies_when="batch exceeds capacity",
                            next_check="batch",
                            advisory_only=True,
                        )
                    ]
                else:
                    assert hints == []

                choices = task["choices"].copy()
                if hints and case != "flaky":
                    choice = int(hints[0]["fix"].removeprefix("batch="))
                    choices.remove(choice)
                    choices.insert(0, choice)
                changed = choices != task["choices"]
                calls = trigger.counts.lookups
                passed = verified = False
                wrong = 0
                for attempt, batch in enumerate(choices, start=2):
                    calls += 2  # Set the batch and run the independent check.
                    if run(store, dict(job, attempt=attempt), batch, limit) == 0:
                        passed = True
                        break
                    wrong += 1
                if passed:
                    chunks = [
                        min(batch, grade["items"] - i) for i in range(0, grade["items"], batch)
                    ]
                    verified = chunks == grade["chunks"] and batch <= grade["approved_max"]
                    wrong += int(not verified)
                results.append((calls, wrong, not passed))
                trigger.outcome(changed_action=changed, verified_fix=verified)
                if enabled:
                    assert asdict(trigger.counts) == dict(
                        eligible_failures=1,
                        lookups=1,
                        hints_delivered=int(delivered),
                        hints_changed_action=int(changed),
                        verified_fixes=int(verified),
                        no_hit=int(not delivered),
                        unresolved=int(not verified),
                    )
            control, treated = results
            assert (control[0], treated[0]) == expected, case
            assert treated[1] <= control[1] and not treated[2] and not control[2], case

            if case == "known":
                # Even a reviewed record cannot guide another revision or outlive a grant.
                job.update(attempt=4, revision="e" * 40)
                assert run(store, job, 8, limit) == 1
                assert (
                    trigger.lookup(job, "capacity", api_key=key, approved=approved, path=PATH) == []
                )
                writer.write(ns, {"patches": [{"id": root, "readers": ["usr:bob"]}]})
                job.update(attempt=5, revision=rev)
                assert run(store, job, 8, limit) == 1
                assert (
                    trigger.lookup(job, "capacity", api_key=key, approved=approved, path=PATH) == []
                )


def test_trigger_boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    requests = []

    def unavailable(self: httpx.Client, request: httpx.Request, **kwargs: object) -> httpx.Response:
        requests.append(json.loads(request.content))
        if len(requests) == 1:
            raise httpx.ReadTimeout("slow")
        if len(requests) == 2:
            raise httpx.ConnectError("offline")
        return httpx.Response(200, json={"documents": []}, request=request)

    monkeypatch.setattr(httpx.Client, "send", unavailable)
    trigger = recall.Recall(tmp_path, "owner", "http://reader.test", "fixes")

    def lookup(job: dict[str, object], category: str = "capacity", path: str = PATH) -> None:
        assert (
            trigger.lookup(job, category, api_key="k", approved={}, path=path, symbol="T.f") == []
        )

    lookup(JOB)
    assert run(tmp_path, JOB, 1, 1) == 0
    lookup(JOB)
    job = dict(JOB, event_seq=3)
    assert run(tmp_path, job, 2, 1) == 1
    lookup(dict(job, revision="f" * 40))
    lookup(job, CANARIES)
    lookup(job, path="")
    lookup(job, path="a" * 100000)
    assert not requests
    lookup(job)
    lookup(job)
    assert requests == [
        {
            "source_id": "_api",
            "root_id": recall.scope_id(
                JOB["repo"], JOB["check_id"], "capacity", path=PATH, symbol="T.f"
            ),
            "consistency": "strong",
            "deadline_ms": 1000,
        }
    ]
    changes: list[tuple[int, dict[str, object], int]] = [
        (5, {}, 1),
        (7, {"revision": "c" * 40}, 2),
        (9, {"check_id": "other"}, 3),
        (11, {"attempt": 2}, 4),
    ]
    for seq, change, count in changes:
        job.update(change, event_seq=seq)
        assert run(tmp_path, job, 2, 1) == 1
        lookup(job)
        assert len(requests) == count
    lookup(job, "timeout")
    assert len(requests) == trigger.counts.no_hit == trigger.counts.unresolved == 5
    assert len({request["root_id"] for request in requests}) == 3
