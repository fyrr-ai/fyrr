"""Task findings through the trusted runner and a real reader and writer."""

import importlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchRequest

from .conftest import ROOT, WRITE_TIMEOUT, Deployment


def test_task_memory(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    memory = importlib.import_module("task_memory")
    namespace = "task-memory-" + uuid4().hex[:12]
    database = tmp_path / "job state.sqlite"
    now = 100
    job = memory.Job("team", "payments", "fix", "abc", "retry", "a1", "ann", 200)
    current = True
    writes: list[bytes] = []
    offline = False

    class LoseAnswer(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if offline and request.url.path.endswith("/write-key"):
                raise httpx.ReadTimeout("offline")
            response = super().handle_request(request)
            if request.url.path.endswith("/documents") and b'"idempotency_key"' in request.content:
                writes.append(request.content)
                if len(writes) == 1:
                    response.read()
                    assert response.status_code == 200
                    raise httpx.ReadTimeout("lost after publication")
            return response

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            transport=LoseAnswer(),
        ) as client,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        notes = "personal-" + uuid4().hex[:12]
        client.write(
            notes,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [{"id": "f1", "text": "private note", "readers": ["usr:ann"]}],
            },
        )
        lookup: FetchRequest = {"source_id": "_api", "root_id": "f1", "consistency": "strong"}
        incident = True
        evidence = "sources-" + uuid4().hex[:12]
        client.write(
            evidence,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": "payments", "text": "repo", "readers": ["usr:ann", "usr:bob"]},
                    {"id": "incident:7", "text": "incident", "readers": ["usr:ann"]},
                ],
            },
        )

        def can_read(context: object, actor: str, ref: str) -> bool:
            if ref == "incident:7" and not incident:
                raise TimeoutError
            reader = {"ann": ann, "bob": bob}[actor]
            return bool(reader.fetch(evidence, {**lookup, "root_id": ref})["documents"])

        def restart() -> Any:
            return memory.TaskMemory(
                client, namespace, "usr:admin", database, lambda _: current, can_read, lambda: now
            )

        runner = restart()
        runner.setup()
        save = {
            "op": "remember",
            "id": "f1",
            "text": "Čaj 📦",
            "reason": "timeout",
            "evidence_refs": ["incident:7"],
        }
        recall = {"op": "recall", "id": "f1"}
        denied = {"error": "withheld"}
        for bad in ({"author": "bob"}, {"readers": ["bob"]}, {"text": ""}, {"text": "č" * 9000}):
            assert runner.run(job, "ann", save | bad) == {"error": "invalid_request"}
        saved = runner.run(job, "ann", save)
        assert saved == {
            "kind": "task_finding",
            "id": "f1",
            "author": "ann",
            "tenant": "team",
            "repo": "payments",
            "branch": "fix",
            "revision": "abc",
            "task": "retry",
            "assignment": "a1",
            "expires_at": 200,
            "readers": ["ann"],
            "version": 1,
            "supersedes": None,
            "text": "Čaj 📦",
            "reason": "timeout",
            "evidence_refs": ["incident:7"],
        }
        assert len(writes) == 2 and writes[0] == writes[1]
        assert (
            json.loads(client.fetch(namespace, lookup)["documents"][0]["records"][0]["text"])
            == saved
        )
        assert runner.run(job, "ann", save) == runner.run(job, "ann", recall) == saved
        assert runner.run(job, "bob", recall) == denied
        shared = replace(job, readers=("bob",))
        assert not bob.fetch(namespace, lookup)["documents"]
        assert not bob.query(namespace, {"query": "Čaj", "consistency": "strong"})["hits"]
        assert bob.aggregate(
            namespace, {"aggregations": [{"op": "count"}], "consistency": "strong"}
        )["groups"][0]["values"] == [0]
        incident = False
        assert runner.run(job, "ann", recall) == denied
        incident = True
        assert runner.run(job, "ann", recall) == saved
        for other in (
            replace(job, revision="new"),
            replace(job, assignment="a2"),
            replace(job, tenant="other"),
        ):
            assert runner.run(other, "ann", recall) == denied

        def correct(text: str) -> dict[str, Any]:
            result: dict[str, Any] = restart().run(
                job,
                "ann",
                {"op": "correct", "id": "f1", "version": 1, "text": text, "reason": "retested"},
            )
            return result

        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(correct, ["once", "twice"]))
        results.remove({"error": "stale_edit"})
        edited = runner.run(job, "ann", {"op": "inspect", "id": "f1"})
        assert results == [edited] and edited["text"] in ("once", "twice")
        assert edited == saved | {
            "text": edited["text"],
            "reason": "retested",
            "version": 2,
            "supersedes": 1,
        }
        assert runner.run(shared, "ann", save | {"id": "f2"})["version"] == 1
        second = recall | {"id": "f2"}
        assert runner.run(shared, "bob", second) == denied  # Repository only.
        client.write(
            evidence, {"patches": [{"id": "incident:7", "readers": ["usr:ann", "usr:bob"]}]}
        )
        assert runner.run(shared, "bob", second)["text"] == "Čaj 📦"
        assert runner.run(shared, "bob", second | {"op": "inspect"}) == denied
        assert runner.run(shared, "bob", recall) == denied  # Saved audience is still private.
        incident = False
        withdraw = {"op": "withdraw", "id": "f1", "version": 2}
        assert runner.run(job, "ann", withdraw | {"version": 1}) == {"error": "stale_edit"}
        assert runner.run(job, "ann", withdraw) == {"status": "withdrawn", "id": "f1"}
        assert not client.fetch(namespace, lookup)["documents"]
        for retry in (save, recall, withdraw):
            assert restart().run(job, "ann", retry) == denied

        incident = True
        assert runner.run(shared, "ann", save | {"id": "f4"})["version"] == 1
        cancel = {"op": "withdraw", "id": "f4", "version": 1}
        assert runner.run(shared, "bob", cancel) == denied
        assert runner.run(replace(shared, tenant="other"), "ann", cancel) == denied
        client.write(evidence, {"patches": [{"id": "incident:7", "readers": ["usr:bob"]}]})
        fourth = recall | {"id": "f4"}
        assert runner.run(shared, "ann", fourth) == denied
        assert runner.run(shared, "bob", fourth)["version"] == 1
        assert runner.run(shared, "ann", cancel) == {"status": "withdrawn", "id": "f4"}
        assert restart().run(shared, "bob", fourth) == denied

        current = False
        assert runner.run(shared, "ann", second) == denied
        current = True
        assert restart().run(shared, "ann", second) == denied

        assert (
            runner.run(job, "ann", save | {"id": "f3", "evidence_refs": ["payments"]})["version"]
            == 1
        )
        now = 200
        offline = True
        third = recall | {"id": "f3"}
        assert restart().run(job, "ann", third) == denied
        offline = False
        now = 199
        assert restart().run(job, "ann", third) == denied
        with closing(sqlite3.connect(database)) as db:
            status = "SELECT deleted,copies_removed FROM retired WHERE id='f3'"
            assert db.execute(status).fetchone() == (0, 0)
            restart().cleanup("f3")
            assert db.execute(status).fetchone() == (1, 0)
        assert ann.fetch(notes, lookup)["documents"][0]["records"][0]["text"] == "private note"
        assert not bob.fetch(notes, lookup)["documents"]


@pytest.mark.parametrize("op", ["withdraw", "inspect"])
def test_retire_in_flight(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    memory = importlib.import_module("task_memory")
    namespace = "task-memory-" + uuid4().hex[:12]
    job = memory.Job("team", "payments", "fix", "abc", "retry", "a1", "ann", 200, ("bob",))
    held: list[bytes] = []
    hold = True
    current = True

    class DelayWrite(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if hold and request.url.path.endswith("/documents") and b'"upserts"' in request.content:
                held.append(request.content)
                raise httpx.ReadTimeout("still in flight")
            return super().handle_request(request)

    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
        transport=DelayWrite(),
    ) as client:

        def restart() -> Any:
            return memory.TaskMemory(
                client,
                namespace,
                "usr:admin",
                tmp_path / "jobs",
                lambda _: current,
                lambda *_: True,
                lambda: 100,
            )

        runner = restart()
        runner.setup()
        save = {
            "op": "remember",
            "id": "f",
            "text": "once",
            "reason": "timeout",
            "evidence_refs": ["incident:7"],
        }
        assert runner.run(job, "ann", save) == {"error": "unavailable"}
        assert len(held) == 2 and held[0] == held[1]
        hold = False
        denied = {"error": "withheld"}
        withdraw = {"op": "withdraw", "id": "f", "version": 1}
        assert restart().run(job, "bob", withdraw) == denied
        assert restart().run(replace(job, author="bob"), "bob", withdraw) == denied
        assert restart().run(replace(job, task="other"), "ann", withdraw) == denied
        assert restart().run(job, "ann", withdraw | {"id": "unknown"}) == denied
        assert restart().run(job, "ann", save | {"text": "different"}) == {"error": "stale_edit"}
        if op == "withdraw":
            assert restart().run(job, "ann", withdraw) == {"status": "withdrawn", "id": "f"}
        else:
            current = False
            assert restart().run(job, "ann", {"op": "inspect", "id": "f"}) == denied
            current = True

        # The guide writer has no delete retention. Even a late publication must stay hidden.
        assert client.write(namespace, json.loads(held[0]))["upserted"] == 1
        assert restart().run(job, "bob", {"op": "recall", "id": "f"}) == denied
        assert restart().run(job, "ann", save) == denied
