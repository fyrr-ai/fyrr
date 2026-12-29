"""Replay a payment regression through the private write API and the local reader."""

import importlib.util
import json
import socket
from typing import Any
from urllib.parse import urlsplit

import pytest

from fyrr_client import Client
from fyrr_client.models import WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_deployment import fresh_namespace

spec = importlib.util.spec_from_file_location(
    "history", ROOT / "examples/software-factory/code_history/history.py"
)
assert spec and spec.loader
history = importlib.util.module_from_spec(spec)
spec.loader.exec_module(history)

PROJECT = "demo/shop"
OLD, NEW = "src/platby/účtuj.py", "src/nové platby/handler.py"
SETTINGS: dict[str, object] = dict(
    history_depth=20, pull_requests=True, issues=True, incidents=True, checks=True
)
REPO = ["usr:ann", "usr:bob"]


def row(key: str, kind: str, day: int, text: str) -> WriteRow:
    return {
        "id": key,
        "project": PROJECT,
        "source_type": kind,
        "source_uri": f"https://example.test/{key}",
        "updated_at": f"2026-01-{day:02}T00:00:00Z",
        "readers": REPO,
        "text": text,
    }


def two_records(key: str, kind: str, day: int, first: str, second: str) -> WriteRow:
    doc = row(key, kind, day, "")
    del doc["text"]
    doc["sections"] = [
        {"text": first, "location": {"kind": "heading", "index": 0}},
        {"text": second},
    ]
    return doc


def snapshot(
    key: str,
    kind: str,
    day: int,
    commit: str,
    status: str,
    text: str,
    *,
    branch: str = "main",
    path: str = NEW,
    **fields: str,
) -> WriteRow:
    data = dict(path=path, branch=branch, commit=commit, status=status, text=text, **fields)
    return row(key, kind, day, json.dumps(data, ensure_ascii=False))


def test_payment_history(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = fresh_namespace()
    first, bad, revert, backport = (c * 40 for c in "abcd")
    rejected = "Opakovat platbu? Ne, zákazník zaplatí dvakrát."
    changes = [
        two_records(
            "initial",
            "github-commit",
            1,
            f"{first}\n{first[:12]}\nImplement payments\n" + "žluť " * 2000 + "\n",
            "platba " * 1000 + f"\n{OLD}",
        ),
        two_records("inline", "github-pr", 2, "Opakovat platbu 2", f"Zamítnuto pro {OLD}:42"),
        snapshot(
            "rejected",
            "review",
            2,
            "e" * 40,
            "closed",
            rejected,
            path=OLD,
            branch="deleted/experiment",
        ),
        snapshot("rename", "git-change", 3, bad, "rename", "Retry on timeout", previous_path=OLD),
        snapshot("failure", "check", 4, bad, "failed", "Double charge") | {"readers": ["usr:bob"]},
        snapshot("undo", "git-change", 5, revert, "fix", f"This reverts commit {bad}."),
        snapshot(
            "backport",
            "git-change",
            6,
            backport,
            "fix",
            f"Hotfix\n(cherry picked from commit {revert})",
            branch="stable",
        ),
        snapshot(
            "retry",
            "review",
            7,
            "f" * 40,
            "open",
            "Žluťoučký " * 800 + "Opakovat platbu with an idempotency key",
            branch="retry",
        ),
        row("ticket", "github-issue", 8, f"Retry safely in `{NEW}`"),
        row("sentence", "github-pr", 9, f"Retry on timeout in {NEW}."),
        row("suffix", "github-pr", 9, f"Retry on timeout in {NEW}.bak"),
        row("irrelevant", "github-pr", 9, f"other/{NEW}"),
        row("other", "github-pr", 9, NEW) | {"project": "demo/other"},
    ]
    incident = snapshot("INC-782", "incident", 4, bad, "resolved", "private outage")
    incident["readers"] = ["usr:bob"]

    def lookup(reader: Client, settings: dict[str, object] = SETTINGS) -> dict[str, Any]:
        connect = socket.socket.connect

        def local(sock: socket.socket, address: tuple[str, int]) -> None:
            assert address == ("127.0.0.1", urlsplit(deployment.reader_url).port)
            connect(sock, address)

        with monkeypatch.context() as patch:
            patch.setattr(socket.socket, "connect", local)
            result: dict[str, Any] = history.trace(
                reader,
                namespace,
                PROJECT,
                NEW,
                settings=settings,
                default="main",
                releases={"stable"},
                proposal="opakovat platbu",
            )
        return result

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
        writer.write(namespace, {"settings": {"write_api": {"open": False}}, "upserts": changes})
        before = lookup(ann)
        writer.write(namespace, {"upserts": [incident]})
        answer = lookup(ann)
        assert answer == before
        assert "INC-782" not in str(answer) and "private outage" not in str(answer)
        assert answer["unavailable_sources"] == ["code"]
        assert answer["history_gaps"] == ["checks", "code", "incidents"]
        assert "Cause unknown" in answer["uncertainty"]
        assert not any(e["candidate_first_bad"] for e in answer["timeline"])
        assert "failure" not in str(answer)
        full = lookup(bob)
        assert full["history_gaps"] == ["code"]
        evidence = {e["root_id"]: e for e in full["timeline"]}
        assert evidence["INC-782"]["text"] == "private outage"
        assert list(evidence) == [
            "rejected",
            "rename",
            "INC-782",
            "failure",
            "undo",
            "backport",
            "retry",
            "initial",
            "inline",
            "sentence",
            "ticket",
        ]
        for key, event in evidence.items():
            assert event["source_id"] == "_api" and event["record_id"]
            assert event["uri"] == f"https://example.test/{key}"
            assert event["possible_duplicate"] == (key in {"inline", "rejected", "retry"})
            assert event["candidate_first_bad"] == (key == "rename")
        assert evidence["initial"]["commit"] == first
        assert evidence["rejected"]["text"] == rejected
        assert evidence["rejected"]["applicability"] == "unmerged"
        assert evidence["rejected"]["path"] == evidence["rename"]["previous_path"] == OLD
        assert evidence["inline"]["text"] == f"Zamítnuto pro {OLD}:42"
        assert evidence["undo"]["reverts"] == bad
        assert evidence["undo"]["applicability"] == "default"
        assert evidence["backport"]["cherry_pick_of"] == revert
        assert evidence["backport"]["applicability"] == "release"
        assert evidence["retry"]["status"] == "open"
        assert "idempotency key" in evidence["retry"]["text"]
        assert len(evidence["retry"]["text"]) <= 512
        partial = lookup(bob, {"history_depth": 0, "issues": True, "pull_requests": False})
        assert [e["root_id"] for e in partial["timeline"]] == ["ticket"]
        assert partial["unavailable_sources"] == [
            "checks",
            "code",
            "commits",
            "incidents",
            "pull_requests",
        ]
        assert partial["uncertainty"] and partial["history_gaps"] == partial["unavailable_sources"]
        assert lookup(bob, {})["timeline"] == []
        writer.write(namespace, {"patches": [{"id": "rejected", "readers": ["usr:ann"]}]})
        assert "rejected" not in str(lookup(bob))
        assert rejected in str(lookup(ann))
        no_checks = lookup(bob, dict(SETTINGS, checks=False))
        assert "private outage" in str(no_checks)
        assert not any(e["candidate_first_bad"] for e in no_checks["timeline"])
        tickets = [row(f"extra-{i}", "github-issue", 9, NEW) for i in range(6)]
        writer.write(namespace, {"upserts": tickets})
        capped = lookup(ann, {"issues": True})
        assert len(capped["timeline"]) == 5 and "issues" in capped["history_gaps"]
