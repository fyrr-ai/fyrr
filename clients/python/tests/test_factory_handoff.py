"""Two authenticated workers exchange a finding through a private runner."""

import importlib
import inspect
import json
import os
import sqlite3
import subprocess
import threading
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from functools import partial
from http.client import HTTPConnection
from io import StringIO
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment, FixtureKey

# Give the runner its own guide deployment and per-key request budget.
deployment = pytest.fixture(inspect.unwrap(conftest.deployment))


def invoke_handoff(
    url: str,
    token_for: Callable[[str], str],
    binary: str,
    actor: str,
    *args: str,
    body: object = None,
    code: int = 0,
) -> dict[str, Any]:
    result = subprocess.run(
        [binary, *args],
        env={
            "FYRR_HANDOFF": url,
            "FYRR_HANDOFF_KEY": FixtureKey(token_for(actor)),
            "PATH": os.environ["PATH"],
        },
        input=json.dumps(body, ensure_ascii=False).encode() if body else b"",
        capture_output=True,
        timeout=20,
    )
    assert result.returncode == code
    assert not (result.stdout if code else result.stderr)
    reply: dict[str, Any] = json.loads(result.stderr if code else result.stdout)
    return reply


def test_factory_handoff(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    memory = importlib.import_module("task_memory")
    handoff = importlib.import_module("handoff")
    namespace = "task-memory-" + uuid4().hex[:12]
    sources = "sources-" + uuid4().hex[:12]
    store = tmp_path / "job store"
    store.mkdir(mode=0o700)
    database = store / "jobs.sqlite"
    job = memory.Job("team", "repo", "fix", "abc", "retry", "a1", "bob", 200, ("ann",))
    live = job
    reviewer: str | None = None
    passed = False
    now = 100
    wakes: list[str] = []
    received: list[dict[str, Any]] = []
    mode = "deferred"
    note = {"text": "Čaj 📦", "reason": "timeout", "evidence_refs": ["src/košík.py"]}
    denied = {"error": "withheld"}
    invalid = {"error": "invalid_request"}
    stale = {"error": "stale_edit"}
    fault = ""

    class Interrupt(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal fault
            if fault == "fetch" and request.url.path.endswith("/fetch"):
                fault = ""
                raise httpx.ReadTimeout("no confirmation")
            response = super().handle_request(request)
            if request.url.path.endswith("/documents") and response.status_code == 200:
                if fault == "confirm":
                    fault = "fetch"
                elif fault == "delete":
                    response.read()
                    fault = ""
                    raise SystemExit
            return response

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            transport=Interrupt(),
            max_retries=0,
        ) as admin,
        Client(deployment.reader_url, api_key=deployment.read_key, max_retries=0) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key, max_retries=0) as bob,
    ):
        admin.write(
            sources,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": "src/košík.py", "text": "retry", "readers": ["usr:ann", "usr:bob"]}
                ],
            },
        )

        def can_read(context: object, actor: str, ref: str) -> bool:
            reader = {"ann": ann, "bob": bob}[actor]
            return ref == "repo" or bool(
                reader.fetch(
                    sources, {"source_id": "_api", "root_id": ref, "consistency": "strong"}
                )["documents"]
            )

        def restart() -> Any:
            return memory.TaskMemory(
                admin,
                namespace,
                "usr:admin",
                database,
                lambda context: context == replace(live, readers=context.readers),
                can_read,
                lambda: now,
            )

        def wake(key: str) -> None:
            if mode == "stop":
                raise SystemExit
            wakes.append(key)
            if mode in ("direct", "cli"):
                if mode == "cli":
                    received.append(worker("ann", "recall", key))
                else:
                    received.append(run("ann", key, "recall"))
                raise TimeoutError("lost ack")
            if mode == "failed":
                raise OSError("private routing details")

        def run(
            actor: str, key: str, *argv: str, body: object = None, context: Any = job
        ) -> dict[str, Any]:
            runner = handoff.Handoff(
                restart(), reviewer, lambda *_: passed, {"ann": wake}.__getitem__
            )
            result: dict[str, Any] = runner.run(
                context, actor, key, list(argv), StringIO(json.dumps(body, ensure_ascii=False))
            )
            return result

        store.chmod(0o750)
        with pytest.raises(PermissionError):
            run("bob", uuid4().hex, "remember", body=note)
        store.chmod(0o700)
        restart().setup()
        private = uuid4().hex
        assert run("bob", private, "send", "eve", body=note) == denied
        for bad in (
            {"tenant": "foreign"},
            {"expires_at": 201},
            {"readers": ["eve"]},
            {"text": ""},
            {"text": "č" * 20000},
        ):
            assert run("bob", uuid4().hex, "remember", body=note | bad) == invalid
        assert run("bob", private, "send", "ann", body=note | {"text": "\ud800"}) == invalid
        assert run("bob", private, "remember", body=note) == {
            "id": private,
            "version": 1,
            "status": "saved",
        }
        assert run("bob", private, "recall")["text"] == note["text"]
        assert run("ann", private, "recall") == denied
        assert run("bob", private, "send", "ann", body=note) == denied
        assert not wakes

        key = uuid4().hex
        fault = "confirm"
        unavailable = {"id": key, "version": 1, "status": "unavailable"}
        original = {"text": note["text"], "reason": note["reason"]}
        assert run("bob", key, "send", "ann", body=note) == unavailable | {"version": 0}
        for version in ("0", "-1", str(2**63 - 1), "9" * 30):
            assert run("bob", key, "withdraw", version) == invalid
            assert run("bob", key, "replace", version, body=original) == invalid
        assert run("bob", key, "inspect") == unavailable | original
        assert not wakes
        # The named recipient became the reviewer while confirmation was missing.
        reviewer, passed = "ann", True
        mode = "direct"
        delivery = {"id": key, "version": 1, "status": "received"}
        assert run("bob", key, "send", "ann", body=note) == delivery
        fault = "fetch"
        assert run("bob", key, "inspect") == unavailable
        assert run("bob", key, "inspect") == delivery | original
        assert run("bob", key, "send", "ann", body=note) == delivery
        assert wakes == [key]
        assert received == [delivery | {"text": "Čaj 📦", "reason": "timeout"}]
        assert run("ann", key, "recall") == received[0]
        assert not ann.fetch(
            namespace, {"source_id": "_api", "root_id": key, "consistency": "strong"}
        )["documents"]
        for other in (
            replace(job, tenant="elsewhere"),
            replace(job, revision="def"),
            replace(job, branch="main"),
            replace(job, assignment="a2"),
        ):
            assert run("ann", key, "recall", context=other) == denied
        for ref in (key, private, uuid4().hex):
            for op in ("inspect", "recall"):
                assert run("eve", ref, op) == denied
        assert run("ann", key, "withdraw", "1") == denied

        edit = {"text": "oprava", "reason": "retested"}
        pending = {"id": key, "version": 2, "status": "pending"}
        fault = "confirm"
        assert run("bob", key, "replace", "1", body=edit) == unavailable
        undelivered = pending | edit | {"status": "unavailable"}
        assert run("bob", key, "inspect") == undelivered
        assert run("bob", key, "replace", "1", body=original) == stale
        mode = "stop"
        with pytest.raises(SystemExit):
            run("bob", key, "replace", "1", body=edit)
        assert run("bob", key, "inspect") == undelivered
        assert wakes == [key]
        mode = "deferred"
        assert run("bob", key, "replace", "1", body=edit) == pending
        assert wakes == [key, key]
        assert run("bob", key, "replace", "1", body=edit) == stale
        assert run("bob", key, "withdraw", "1") == stale
        assert run("bob", key, "inspect") == pending | edit
        assert run("ann", wakes[-1], "recall") == pending | edit | {"status": "received"}
        withdrawn = pending | {"status": "withdrawn"}
        fault = "delete"
        with pytest.raises(SystemExit):
            run("bob", key, "withdraw", "2")
        assert run("bob", key, "inspect") == withdrawn
        assert run("bob", key, "withdraw", "2") == withdrawn
        assert run("ann", key, "recall") == denied
        assert run("bob", key, "inspect") == withdrawn
        assert run("eve", key, "inspect") == denied

        for address in (("ann", "--conclusion"), ("ann",), ("reviewer",)):
            reviewer = None if len(address) == 2 else "ann"
            key = uuid4().hex
            passed = False
            assert run("bob", key, "send", *address, body=note)["status"] == "pending"
            if address == ("ann",):
                assert run("bob", key, "send", "reviewer", body=note) == denied
                reviewer = None
            else:
                assert run("bob", key, "send", "ann", body=note) == denied
            assert run("ann", key, "recall") == denied
            passed = True
            assert run("ann", key, "recall")["text"] == note["text"]
            if address == ("ann",):
                assert run("bob", key, "send", "ann", body=note) == delivery | {"id": key}
                named = key

        key = uuid4().hex
        assert run("bob", key, "send", "reviewer", body=note)["status"] == "pending"
        count = len(wakes)
        assert run("bob", key, "send", "reviewer", body=note)["status"] == "pending"
        assert len(wakes) == count
        reviewer = "eve"
        assert run("ann", key, "recall") == denied
        assert run("eve", key, "recall", context=replace(job, readers=("eve",))) == denied
        live = replace(job, assignment="a2", readers=("eve",))
        assert run("eve", key, "recall", context=live) == denied
        assert run("ann", key, "recall") == denied
        failed = {"id": key, "version": 1, "status": "unavailable"}
        assert run("bob", key, "inspect") == failed

        for drift in (replace(job, branch="main"), replace(job, revision="def")):
            live = job
            key = uuid4().hex
            assert run("bob", key, "send", "ann", body=note)["status"] == "pending"
            live = drift
            assert run("ann", key, "recall") == denied
            assert run("bob", key, "inspect") == failed | {"id": key}

        live = job
        key = uuid4().hex
        mode = "failed"
        assert run("bob", key, "send", "ann", body=note) == failed | {"id": key}
        reviewer, passed = "ann", False
        mode = "deferred"
        assert run("bob", key, "send", "ann", body=note) == failed | {
            "id": key,
            "status": "pending",
        }
        reviewer = None
        assert run("ann", key, "recall") == denied
        passed = True
        admin.write(sources, {"patches": [{"id": "src/košík.py", "readers": ["usr:bob"]}]})
        assert run("ann", key, "recall") == denied
        unavailable = failed | {"id": key}
        assert run("bob", key, "inspect") == unavailable | {"text": "Čaj 📦", "reason": "timeout"}
        count = len(wakes)
        assert run("bob", key, "send", "ann", body=note) == unavailable
        assert len(wakes) == count
        admin.write(
            sources, {"patches": [{"id": "src/košík.py", "readers": ["usr:bob", "usr:ann"]}]}
        )
        assert run("bob", key, "send", "ann", body=note)["status"] == "pending"
        assert run("bob", private, "withdraw", "2") == stale
        fault = "fetch"
        assert run("bob", named, "withdraw", "1") == failed | {"id": named}
        now = 200
        # The runner can also retire expired records directly through task memory.
        for ref in (private, named):
            assert restart().run(job, "bob", {"op": "inspect", "id": ref}) == denied
            assert run("bob", ref, "inspect") == failed | {"id": ref}
        assert run("ann", key, "recall") == denied
        assert run("bob", key, "inspect") == unavailable
        with closing(sqlite3.connect(database)) as db:
            assert db.execute("SELECT count(*) FROM handoffs").fetchone() == (9,)

        tokens = {actor: uuid4().hex for actor in ("ann", "bob", "eve")}
        identities = {token: (job, actor) for actor, token in tokens.items()}
        authenticated = threading.Event()

        def authenticate(token: str) -> tuple[Any, str] | None:
            identity = identities.get(token)
            authenticated.set()
            return identity

        runner = handoff.Handoff(restart(), None, lambda *_: passed, {"ann": wake}.__getitem__)
        server = handoff.callback(runner, authenticate)
        url = f"http://127.0.0.1:{server.server_port}"

        invoke = partial(invoke_handoff, url, tokens.__getitem__)

        with server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                with httpx.Client(trust_env=False) as client:
                    for auth in ({}, {"Authorization": "Bearer unknown"}):
                        response = client.post(url, headers=auth, json={})
                        assert response.status_code == 401 and response.json() == denied
                    auth = {"Authorization": f"Bearer {tokens['bob']}"}
                    envelope = {"argv": ["remember"], "body": note, "id": None}
                    for bad in ({"actor": "ann"}, {"argv": ["recall"]}, {"id": 42}):
                        response = client.post(url, headers=auth, json=envelope | bad)
                        assert response.status_code == 400 and response.json() == invalid
                    oversized = json.dumps(envelope).encode().ljust(32 * 1024 + 1)
                    response = client.post(
                        url, headers=auth | {"Content-Type": "application/json"}, content=oversized
                    )
                    assert response.status_code == 400 and response.json() == invalid
                    with patch.object(runner, "run", side_effect=RuntimeError):
                        response = client.post(url, headers=auth, json=envelope)
                    assert response.status_code == 503
                    assert response.json() == {"error": "unavailable"}

                # Revoke the token after the header check but before sending the body.
                now = 100
                key, unsaved = uuid4().hex, uuid4().hex
                for actor, request in (
                    ("ann", {"argv": ["recall"], "body": None, "id": key}),
                    ("bob", envelope | {"id": unsaved}),
                ):
                    token = tokens[actor]
                    raw = json.dumps(request).encode()
                    authenticated.clear()
                    conn = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
                    with closing(conn):
                        conn.putrequest("POST", "/")
                        conn.putheader("Authorization", f"Bearer {token}")
                        conn.putheader("Content-Type", "application/json")
                        conn.putheader("Content-Length", str(len(raw)))
                        conn.endheaders()
                        assert authenticated.wait(5)
                        del identities[token]
                        if actor == "ann":
                            assert run("bob", key, "send", "ann", body=note)["status"] == "pending"
                        conn.send(raw)
                        reply = conn.getresponse()
                        assert reply.status == 401 and json.load(reply) == denied
                    identities[token] = (job, actor)
                assert run("bob", unsaved, "inspect") == denied

                binaries = ["fyrr"]
                if reader_bin := os.getenv("FYRR_READER_BIN"):
                    binaries.append(reader_bin)
                for binary in binaries:
                    worker = partial(invoke, binary)
                    live, now, reviewer, passed = job, 100, None, False
                    runner.reviewer = None
                    bad_note = note | {"text": ""}
                    assert worker("bob", "remember", body=bad_note, code=2) == invalid
                    saved = worker("bob", "remember", body=note)
                    assert saved["status"] == "saved"
                    assert worker("bob", "remember", "--id", saved["id"], body=note) == saved
                    assert worker("bob", "recall", saved["id"]) == saved | original
                    assert worker("ann", "recall", saved["id"], code=1) == denied

                    # The inbox picks up synchronously, then loses the acknowledgement.
                    mode = "cli"
                    key = uuid4().hex
                    for _ in range(2):
                        assert worker("bob", "send", "ann", "--id", key, body=note) == {
                            "id": key,
                            "status": "received",
                            "version": 1,
                        }
                    assert wakes.count(key) == 1
                    assert worker("bob", "remember", "--id", key, "--inspect") == received[-1]
                    for ref in (saved["id"], key, uuid4().hex):
                        assert worker("eve", "recall", ref, code=1) == denied
                    mode = "deferred"
                    change = ("remember", "--id", key)
                    assert worker("bob", *change, "--replace", "1", body=edit)["version"] == 2
                    assert worker("bob", *change, "--withdraw", "1", code=1) == stale
                    assert worker("ann", "recall", key)["text"] == edit["text"]
                    assert worker("bob", *change, "--withdraw", "2")["status"] == "withdrawn"
                    assert worker("ann", "recall", key, code=1) == denied

                    mode = "failed"
                    failed_send = worker("bob", "send", "ann", body=note)
                    assert failed_send["status"] == "unavailable"
                    mode = "deferred"
                    runner.reviewer = "ann"
                    sent = worker("bob", "send", "reviewer", "--conclusion", body=note)
                    key = sent["id"]
                    assert sent["status"] == "pending"
                    assert worker("ann", "recall", key, code=1) == denied
                    passed = True
                    assert worker("ann", "recall", key)["text"] == "Čaj 📦"
                    for event in ("reassign", "revoke", "expire"):
                        key = worker("bob", "send", "ann", body=note)["id"]
                        if event == "reassign":
                            live = replace(job, assignment="a2", readers=("eve",))
                        elif event == "revoke":
                            identities[tokens["ann"]] = (replace(job, readers=()), "ann")
                        else:
                            now = 200
                        assert worker("ann", "recall", key, code=1) == denied
                        live = job
                        identities[tokens["ann"]] = (job, "ann")
            finally:
                server.shutdown()
                thread.join()
