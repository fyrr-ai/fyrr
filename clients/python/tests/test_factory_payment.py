"""One synthetic payment ticket from a killed worker to a named review."""

import inspect
import json
import os
import secrets
import shutil
import subprocess
import sys
import threading
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import replace
from functools import partial
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
from uuid import uuid4

import pytest

from fyrr_client import Client

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment, FixtureKey
from .test_factory_cross_client_recovery import FACTORY, run_worker
from .test_factory_handoff import invoke_handoff
from .test_factory_memory_review import reader_binaries
from .test_factory_refs import context

GATEWAY = """# Payment retry after timeout
def retry(key):
    return key + "-again"
"""
INCIDENT = "Payment retry incident. The first charge succeeded before timeout. Reuse its key."
CHECK = """
charges = {"order"}
charges.add(retry("order"))
raise SystemExit(7 if len(charges) == 2 else 0)
"""
RESTART = """
import json, sys
event = json.load(sys.stdin)
assert event == {"check_id": "timeout_after_accept", "status": "failed",
                 "next_action": "retry_failed_check"}
"""
REVIEW = """
orders = ["čaj", "coffee"]
raise SystemExit(0 if [retry(key) for key in orders] == orders else 9)
"""


@pytest.fixture
def shop(monkeypatch: pytest.MonkeyPatch) -> Iterator[Deployment]:
    # Extend only a private copy of the guide configuration. Keep the vector cache here too.
    with TemporaryDirectory() as directory:
        root = Path(directory)
        guides = root / "examples/guides"
        guides.mkdir(parents=True)
        (guides / "start").symlink_to(ROOT / "examples/guides/start")
        (root / "examples/quickstart").symlink_to(ROOT / "examples/quickstart")
        # Escape spaces in a caller-supplied temporary directory before the guide starts.
        config = (
            (ROOT / "examples/guides/fyrr.toml")
            .read_text()
            .replace("file:///home/you/.local/share/fyrr/guides", (root / "index").as_uri())
        )
        for role in ("retry", "audit"):
            name = f"FYRR_TEST_PAYMENT_{role.upper()}_KEY"
            monkeypatch.setenv(name, "fyrr_key_" + secrets.token_hex(32))
            config = config.replace(
                "[writer]",
                f"""
[[identity.api_keys]]
name = "{role}"
key = {{ env = "{name}" }}
readers = ["usr:{role}"]

[writer]""",
            )
        (guides / "fyrr.toml").write_text(config)
        monkeypatch.setattr(conftest, "ROOT", root)
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        monkeypatch.setenv("XDG_CACHE_HOME", directory)
        monkeypatch.setenv("TMPDIR", directory)
        yield from inspect.unwrap(conftest.deployment)()
    assert not root.exists()


def check_edit(check: str, event: dict[str, str] | None = None) -> list[int]:
    # Only local fixture code runs. No CLI response, inherited credentials or previous files.
    with TemporaryDirectory() as sandbox:
        script = Path(sandbox) / "check.py"
        exits = []
        for source in (GATEWAY, GATEWAY.replace('key + "-again"', "key")):
            script.write_text(source + check)
            result = subprocess.run(
                [sys.executable, "-I", script],
                cwd=sandbox,
                env={"HOME": sandbox},
                input=json.dumps(event).encode() if event else b"",
                capture_output=True,
                timeout=10,
            )
            exits.append(result.returncode)
        return exits


def test_payment_handoff(shop: Deployment, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(FACTORY))
    memory = import_module("task_memory")
    recovery = import_module("cross_client_recovery")
    refs = import_module("refs.factory_refs")
    handoff = import_module("handoff")
    full = Path(shutil.which("fyrr") or "fyrr")
    reader = reader_binaries()[-1] or full
    keys = {
        "ann": FixtureKey(shop.read_key),
        "bob": FixtureKey(shop.bob_key),
        "retry": FixtureKey(os.environ["FYRR_TEST_PAYMENT_RETRY_KEY"]),
        "audit": FixtureKey(os.environ["FYRR_TEST_PAYMENT_AUDIT_KEY"]),
    }
    with TemporaryDirectory() as directory, ExitStack() as stack:
        store = Path(directory)
        writer = stack.enter_context(
            Client(shop.reader_url, shop.writer_url, api_key=shop.admin_key, timeout=WRITE_TIMEOUT)
        )
        readers = {
            actor: stack.enter_context(Client(shop.reader_url, api_key=key, max_retries=0))
            for actor, key in keys.items()
        }
        team = ["usr:ann", "usr:retry", "usr:audit"]
        writer.write(
            "shop",
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {
                        "id": "gateway",
                        "text": GATEWAY,
                        "readers": [*team, "usr:bob"],
                        "source_uri": "https://example.test/shop/gateway.py",
                    },
                    {
                        "id": "review",
                        "text": INCIDENT,
                        "readers": team,
                        "source_uri": "https://example.test/review/7",
                    },
                ],
            },
        )
        hits = context(full, shop.reader_url, "shop", keys["ann"], question="Payment retry timeout")
        hits.sort(key=lambda hit: hit["root_id"])
        tokens = [hit["evidence_ref"] for hit in hits]

        def reopen(actor: str, citations: list[str]) -> list[dict[str, str]]:
            return context(reader, shop.reader_url, "shop", keys[actor], evidence_refs=citations)

        def verify(actor: str, citations: list[str]) -> None:
            # Maintenance can change committed_at without changing either source revision.
            items = reopen(actor, citations)
            assert [item["text"] for item in items] == [GATEWAY, INCIDENT]
            assert [item["uri"] for item in items] == [
                "https://example.test/shop/gateway.py",
                "https://example.test/review/7",
            ]
            for hit, item in zip(hits, items, strict=True):
                assert item["status"] == "ok" and not item["truncated"]
                assert item["record_id"] == hit["record_id"] and item["revision"] == hit["revision"]

        verify("ann", tokens)
        gateway, review = reopen("bob", tokens)
        assert gateway["text"] == GATEWAY and review == {"status": "unavailable"}
        print("review/7: first charge succeeded | gateway.py:3 changes the retry key")
        print("repo-only: gateway ok, incident unavailable")

        windows = []
        for token, source in zip(tokens, (GATEWAY, INCIDENT), strict=True):
            loc = refs.Location.decode(token)
            assert loc.namespace == "shop" and loc.start == 0
            windows.append(refs.EvidenceRef(*loc[1:], len(source)))
        job = memory.Job(
            "demo",
            "demo/shop",
            "main",
            sha256(GATEWAY.encode()).hexdigest(),
            "payment",
            "first",
            "ann",
            int(time()) + 600,
            ("retry", "bob"),
        )
        plan = recovery.Recovery(job, "first", 1, 1, "timeout_after_accept", "shop", tuple(windows))
        ids = plan.check()["evidence_refs"]
        sources = dict(zip(ids, windows, strict=True))
        sources[job.repo] = windows[0]
        active = job

        def can_read(current: object, actor: str, ref: str) -> bool:
            window = sources[ref]
            page = readers[actor].fetch(
                "shop", {"documents": [window.document()], "consistency": "strong"}
            )
            return (
                current == active
                and not page["document_changed"]
                and not page["metadata"]["stale_version"]
                and not page["metadata"]["degraded"]
                and bool(page["documents"])
            )

        policy = memory.TaskMemory(
            writer,
            "task-memory-payment",
            "usr:admin",
            store / "jobs.sqlite",
            lambda current: current == active,
            can_read,
        )
        policy.setup()
        assert plan.approve(policy)
        run_worker(store, "first", store, plan.check(), "after", check=GATEWAY + CHECK, expected=7)
        assert not list(store.glob("first*"))
        assert plan.resume(store, policy, readers, "bob", current_patch=None) is None
        state = plan.resume(store, policy, readers, "retry", current_patch=None)
        assert state and state["last_verified_stage"] == "check_exited"
        print("timeout_after_accept failed (7) | SIGKILL | sandbox removed")
        assert state["evidence_refs"] == tokens
        verify("retry", state["evidence_refs"])
        event = {key: state[key] for key in ("check_id", "status", "next_action")}
        assert check_edit(RESTART + CHECK, event) == [7, 0]
        print("replacement: 2 citations verified | original 7 | local edit 0")

        approval = plan.approval_id
        assert (
            policy.run(job, job.author, {"op": "withdraw", "id": approval, "version": 1})["status"]
            == "withdrawn"
        )
        active = replace(job, author="retry", assignment="review", readers=("audit",))
        inbox: list[str] = []
        passes: set[tuple[object, str]] = set()
        runner = handoff.Handoff(
            policy,
            "audit",
            lambda job, actor: (job, actor) in passes,
            {"audit": inbox.append}.__getitem__,
        )
        credentials = {actor: uuid4().hex for actor in ("retry", "audit")}
        identities = {token: (active, actor) for actor, token in credentials.items()}
        server = stack.enter_context(handoff.callback(runner, identities.get))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        stack.callback(thread.join)
        stack.callback(server.shutdown)
        cli = partial(
            invoke_handoff, f"http://127.0.0.1:{server.server_port}", credentials.__getitem__
        )
        send = partial(cli, str(full), "retry")
        note = {"text": "Reuse the key.", "reason": "The first charge succeeded."}
        sent = send("send", "audit", "--conclusion", body=note | {"evidence_refs": ids})
        key = sent["id"]
        assert sent["status"] == "pending" and inbox == [key]
        recall = partial(cli, str(reader), "audit", "recall", inbox[0])
        assert recall(code=1) == {"error": "withheld"}

        # A separate check on the local files, before the reviewer gets any conclusion.
        verify("audit", tokens)
        assert check_edit(REVIEW) == [9, 0]
        passes.add((active, "audit"))
        assert recall() == sent | note | {"status": "received"}
        print("review: withheld | independent check passed | received v1")
        edit = {
            "text": "Reuse the key only for the same order.",
            "reason": "Orders have distinct keys.",
        }
        change = partial(send, "remember", "--id", key)
        assert change("--replace", "1", body=edit)["version"] == 2
        assert recall() == sent | edit | {"status": "received", "version": 2}
        assert change("--withdraw", "2")["status"] == "withdrawn"
        assert recall(code=1) == {"error": "withheld"}
        for record in (approval, key):
            assert not writer.fetch(
                policy.namespace, {"source_id": "_api", "root_id": record, "consistency": "strong"}
            )["documents"]
        writer.write("shop", {"deletes": ["gateway", "review"]})
        assert reopen("ann", tokens) == [{"status": "unavailable"}] * 2
    assert not store.exists()
    print("review: v2 limits reuse to the same order | withdrawn | temporary records removed")
