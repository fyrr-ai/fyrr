"""Task findings across an offline deadline, a late write and a backup restore."""

import importlib
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import tempfile
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchRequest

from .conftest import ROOT, WRITE_TIMEOUT

NS = "task-memory-proof"


def config(root: Path, name: str, reader: str, writer: str) -> Path:
    path = root / f"{name}.toml"
    path.write_text(f"""
[namespace]
name = "{NS}"
[namespace.write_api]
open = false
[storage]
uri = "{(root / name).as_uri()}"
[identity]
hashing_key = {{ env = "HASH_KEY" }}
encryption_key = {{ env = "ENC_KEY" }}
[[identity.api_keys]]
name = "runner"
key = {{ env = "RUNNER_KEY" }}
namespace_prefix = "{NS}"
roles = ["read", "write", "admin"]
readers = ["usr:runner"]
[[identity.api_keys]]
name = "worker"
key = {{ env = "WORKER_KEY" }}
namespace_prefix = "source-"
readers = ["usr:bob"]
[writer]
threads = 2
delete_version_retention = "7d"
[writer.serve.admin]
listen = "{writer}"
operator_token = {{ env = "OPERATOR" }}
[reader]
mirror_path = "{root / (name + "-mirror")}"
[reader.http]
listen = "{reader}"
public_url = "http://{reader}/mcp"
""")
    return path


@contextmanager
def serve(path: Path, role: str, endpoint: str) -> Iterator[subprocess.Popen[bytes]]:
    log = path.with_suffix(f".{role}.jsonl")
    proc = subprocess.Popen(
        ["fyrr", "--config", path, role, "serve"],
        env=dict(os.environ, FYRR_OBJECT_STORE_DIAGNOSTICS=str(log)),
    )
    try:
        with httpx.Client(trust_env=False) as probe:
            for _ in range(300):
                assert proc.poll() is None
                try:
                    response = probe.get(f"http://{endpoint}/readyz")
                    if role == "writer" or response.status_code == 200:
                        break
                except httpx.ConnectError:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail(f"{role} did not start")
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=60)


@pytest.fixture
def private_store(tmp_path: Path) -> Iterator[Path]:
    with tempfile.TemporaryDirectory(dir=tmp_path) as directory:
        yield Path(directory)


def test_memory_lifecycle(private_store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    memory = importlib.import_module("task_memory")
    proofs = importlib.import_module("memory_proofs")
    for name in ("HASH_KEY", "ENC_KEY", "OPERATOR"):
        monkeypatch.setenv(name, secrets.token_hex(32))
    for name in ("RUNNER_KEY", "WORKER_KEY"):
        monkeypatch.setenv(name, "fyrr_key_" + secrets.token_hex(32))
    with socket.socket() as first, socket.socket() as second:
        for sock in (first, second):
            sock.bind(("127.0.0.1", 0))
        reader, writer = (f"127.0.0.1:{sock.getsockname()[1]}" for sock in (first, second))
    live, backup, restored = (
        config(private_store, name, reader, writer) for name in ("live", "backup", "restored")
    )

    def command(path: Path, *args: str) -> None:
        subprocess.run(["fyrr", "--config", path, "writer", *args], check=True, timeout=90)

    command(live, "keys")
    database = private_store / "runner state.sqlite"
    job = memory.Job("team", "repo", "fix", "abc", "retry", "a1", "ann", 200, ("bob",))
    now: int | None = 199
    skew = 0
    revision = job.revision
    grants = {"repo", "issue", "build"}
    checks: list[tuple[str, str]] = []
    connected = True

    def can_read(context: object, actor: str, ref: str) -> bool:
        checks.append((actor, ref))
        if actor == "ann":
            return True
        if not connected:
            raise TimeoutError
        return actor == "bob" and ref in grants

    def clock() -> int:
        if now is None:
            raise TimeoutError
        return now + skew

    calls: list[str] = []

    class Count(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            calls.append(request.url.path)
            return super().handle_request(request)

    def restart() -> Any:
        store = memory.TaskMemory(
            client, NS, "usr:runner", database, lambda j: j.revision == revision, can_read, clock
        )
        return proofs.Runner(store, capture=True)

    save = {
        "op": "remember",
        "id": "due",
        "text": "Čaj 📦",
        "reason": "timeout",
        "evidence_refs": ["issue", "build"],
    }
    recall = {"op": "recall", "id": "due"}
    withheld = {"error": "withheld"}
    lookup: FetchRequest = {"source_id": "_api", "root_id": "due", "consistency": "strong"}

    keys = ("due", "later", "skew", "edit", "code")
    with (
        Client(
            f"http://{reader}",
            f"http://{writer}",
            api_key=os.environ["RUNNER_KEY"],
            timeout=WRITE_TIMEOUT,
            max_retries=0,
            transport=Count(),
        ) as client,
        Client(f"http://{reader}", f"http://{writer}", api_key=os.environ["WORKER_KEY"]) as bob,
        serve(live, "writer", writer) as process,
    ):
        runner = restart()
        runner.memory.setup()
        with serve(live, "reader", reader):
            for key in keys:
                assert runner.run(job, "ann", save | {"id": key})["version"] == 1
            original = client.fetch(NS, lookup)["documents"][0]["records"][0]["text"]
            command(live, "namespace", "copy", "--to-config", str(backup))

            # A source credential cannot address even a known memory ID or ask for counts.
            for attempt in (
                lambda: bob.query(NS, {"query": "Čaj"}),
                lambda: next(
                    bob.iter_documents(NS, filter={"field": "root_id", "op": "eq", "value": "due"})
                ),
                lambda: bob.recall(NS, {"count": 1}),
                lambda: bob.prewarm(NS),
                lambda: bob.fetch(NS, lookup),
                lambda: bob.aggregate(NS, {"aggregations": [{"op": "count"}]}),
                lambda: bob.describe_namespace(NS),
                lambda: bob.list_namespaces(),
                lambda: bob.issue_write_key(NS),
                lambda: bob.write(NS, {"deletes": ["due"]}),
            ):
                with pytest.raises(FyrrError) as error:
                    attempt()
                assert error.value.status == 403
            for op in ("query", "search", "fetch", "filter", "aggregate", "export", "list"):
                assert runner.run(job, "bob", recall | {"op": op}) == {"error": "invalid_request"}

            runner.capture = False
            calls.clear()
            assert runner.run(job, "ann", save | {"id": "new"}) == withheld
            assert not calls
            assert runner.run(job, "bob", recall)["text"] == "Čaj 📦"
            assert calls == [f"/v1/namespaces/{NS}/fetch"]
            runner.capture = True
            old = runner.save_page(job, "bob", "edit")
            assert runner.brief(job, "bob", old) == {"text": "Čaj 📦"}
            correction = {
                "op": "correct",
                "id": "edit",
                "version": 1,
                "text": "fixed",
                "reason": "retested",
            }
            assert runner.run(job, "ann", correction)["version"] == 2
            assert runner.page is None and runner.brief(job, "bob", old) == withheld
            edited = runner.save_page(job, "bob", "edit")
            assert runner.brief(job, "bob", edited) == {"text": "fixed"}

            process.terminate()
            assert process.wait(timeout=60) == 0
            publication = client.fetch(NS, lookup)["metadata"]["publication_id"]
            withdraw = {"op": "withdraw", "id": "edit", "version": 2}
            assert runner.run(job, "ann", withdraw) == {"status": "withdrawn", "id": "edit"}
            assert runner.page is None and runner.brief(job, "bob", edited) == withheld
            assert runner.run(job, "bob", recall | {"id": "edit"}) == withheld

            cursor = runner.save_page(job, "bob", "due")
            assert runner.brief(job, "bob", cursor) == {"text": "Čaj 📦"}
            # Same warm publication, actor and key through both interfaces.
            reader_log = live.with_suffix(".reader.jsonl")
            counts = []
            for interface in (runner.memory, runner):
                start = reader_log.read_bytes().count(b"\n")
                assert interface.run(job, "bob", recall)["text"] == "Čaj 📦"
                counts.append(reader_log.read_bytes().count(b"\n") - start)
            assert 0 < counts[1] <= counts[0]
            print("Storage requests per recall (TaskMemory, Runner)", counts)

            grants.remove("build")
            assert runner.brief(job, "bob", cursor) == withheld
            assert runner.run(job, "bob", recall) == withheld
            assert checks[-3:] == [("bob", ref) for ref in ("repo", "issue", "build")]
            grants.add("build")
            cursor = runner.save_page(job, "bob", "due")
            assert cursor and runner.brief(replace(job, readers=()), "bob", cursor) == withheld
            cursor = runner.save_page(job, "bob", "due")
            checks.clear()
            connected = False
            assert cursor and runner.brief(job, "bob", cursor) == withheld
            assert checks == [("bob", "repo")]
            connected = True
            revision = "def"
            assert runner.run(job, "ann", recall | {"id": "code"}) == withheld
            revision = "abc"
            assert restart().run(job, "ann", recall | {"id": "code"}) == withheld

            now = None
            assert runner.run(job, "bob", recall) == withheld
            now, skew = 199, 2
            assert runner.run(job, "bob", recall | {"id": "skew"}) == withheld
            skew = 0
            cursor = runner.save_page(job, "bob", "due")
            assert runner.brief(job, "bob", cursor) == {"text": "Čaj 📦"}
            now = 200
            assert runner.brief(job, "bob", cursor) == withheld
            assert runner.run(job, "ann", save) == withheld
            now = 201
            assert runner.run(job, "bob", recall) == withheld
            assert runner.run(job, "ann", {"op": "inspect", "id": "later"}) == withheld
            page = client.fetch(NS, lookup)
            assert page["metadata"]["publication_id"] == publication
            assert page["documents"][0]["records"][0]["text"] == original

            now = 199  # Neither a clock rollback nor the original job may resurrect a finding.
            with serve(live, "writer", writer):
                runner = restart()
                for key in keys:
                    assert runner.run(job, "bob", recall | {"id": key}) == withheld
                    runner.memory.cleanup(key)
                    assert not client.fetch(NS, {**lookup, "root_id": key})["documents"]
            with serve(live, "writer", writer) as restarted:
                late = client.write(
                    NS,
                    {
                        "upserts": [
                            {"id": "due", "text": original, "readers": ["usr:runner"], "version": 1}
                        ],
                        "conditions": {
                            "due": {"field": "version", "op": "lt", "value": {"row": "version"}}
                        },
                    },
                )
                assert late["skipped"] == 1 and not client.fetch(NS, lookup)["documents"]
                assert restart().run(job, "ann", save) == withheld

                log = live.with_suffix(".writer.jsonl")
                # Wait for the post-write maintenance round, then measure a separate window.
                before = len(calls), len(checks)
                for _ in range(30):
                    mark = log.stat().st_size
                    time.sleep(1)
                    if log.stat().st_size == mark:
                        break
                else:
                    pytest.fail("Writer never settled")
                time.sleep(1)
                assert restarted.poll() is None
                assert mark > 0 and log.stat().st_size == mark
                assert (len(calls), len(checks)) == before

        command(backup, "namespace", "copy", "--to-config", str(restored))
        command(restored, "keys")
        with serve(restored, "writer", writer), serve(restored, "reader", reader):
            runner = restart()
            for key in ("due", "edit"):
                raw = client.fetch(NS, {**lookup, "root_id": key})["documents"]
                assert json.loads(raw[0]["records"][0]["text"])["text"] == "Čaj 📦"
                assert runner.run(job, "bob", recall | {"id": key}) == withheld
            with pytest.raises(FyrrError) as error:
                bob.fetch(NS, lookup)
            assert error.value.status == 403
            runner.purge_restored()
            with closing(sqlite3.connect(database)) as db:
                assert db.execute("SELECT deleted, copies_removed FROM retired").fetchall() == [
                    (1, 0)
                ] * len(keys)
            assert client.aggregate(
                NS, {"aggregations": [{"op": "count"}], "consistency": "strong"}
            )["groups"][0]["values"] == [0]
