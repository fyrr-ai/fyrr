"""Replay a payment regression through the private write API and the local reader."""

import json
import shutil
import socket
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit

import pytest

from fyrr_client import Client
from fyrr_client.models import WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_deployment import fresh_namespace
from .test_factory_refs import context

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_history import history, regression_fixture  # type: ignore[import-not-found]
from code_memory import replay  # type: ignore[import-not-found]
from code_symbols.labelled_sources import File, symbol  # type: ignore[import-not-found]
from code_symbols.lookup import attributes, documents  # type: ignore[import-not-found]
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]

sys.path.pop(0)

FULL = Path(shutil.which("fyrr") or "fyrr")
BINARIES = replay.readers(FULL)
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


@pytest.fixture(params=BINARIES)
def deployment(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Deployment]:
    # Only explicit writes may advance the publication between pinning and lookup.
    with replay.deployment(FULL, request.param, tmp_path, "code_history") as instance:
        yield instance


def test_payment_history(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = fresh_namespace()
    first, bad, revert, backport = (c * 40 for c in "abcd")
    rejected = "Opakovat platbu? Ne, zákazník zaplatí dvakrát."
    retry = "Žluťoučký " * 800 + "Opakovat platbu with an idempotency key"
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
        )
        | {"readers": [*REPO, "usr:admin"]},
        snapshot("rename", "git-change", 3, bad, "rename", "Retry on timeout", previous_path=OLD),
        snapshot("failure", "check", 4, bad, "failed", "Double charge") | {"readers": ["usr:bob"]},
        snapshot("undo", "git-change", 5, revert, "fix", f"This reverts commit {bad}.\r\n"),
        snapshot(
            "backport",
            "git-change",
            6,
            backport,
            "fix",
            f"Hotfix\r\n(cherry picked from commit {revert})\r\n",
            branch="stable",
        ),
        snapshot("retry", "review", 7, "f" * 40, "open", retry, branch="retry"),
        row("ticket", "github-issue", 8, f"Retry safely in `{NEW}`"),
        row("sentence", "github-pr", 9, f"Retry on timeout in {NEW}."),
        row("suffix", "github-pr", 9, f"Retry on timeout in {NEW}.bak"),
        row("irrelevant", "github-pr", 9, f"other/{NEW}"),
        row("other", "github-pr", 9, NEW) | {"project": "demo/other"},
    ]
    name = "účtuj"
    signature = f"def {name}():"
    data = (signature + " return 'platba'").encode()
    fact = symbol("python", name, signature, (0, len(data)))
    (handler,) = documents(File(NEW, data, [fact], repo=PROJECT), sections=True)
    handler["readers"] = REPO
    changes.extend([handler, row("deleted/experiment", "branch", 2, "e" * 40)])
    incident = snapshot("INC-782", "incident", 4, bad, "resolved", "private outage")
    incident["readers"] = ["usr:bob"]

    def lookup(
        reader: Client,
        settings: dict[str, object] = SETTINGS,
        *,
        symbol_name: str | None = None,
    ) -> dict[str, Any]:
        connect = socket.socket.connect

        def local(sock: socket.socket, address: tuple[str, int]) -> None:
            assert address == ("127.0.0.1", urlsplit(deployment.reader_url).port)
            connect(sock, address)

        with monkeypatch.context() as patch:
            patch.setattr(socket.socket, "connect", local)
            result: dict[str, Any]
            if symbol_name is not None:
                result = history.trace_symbol(
                    book,
                    workers[reader],
                    PROJECT,
                    symbol_name,
                    pin=pin,
                    topic="retry",
                    settings=dict(settings, code=True),
                    releases={"stable"},
                    proposal="opakovat platbu",
                )
                return result
            result = history.trace(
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
        writer.write(
            namespace,
            {
                "settings": {"write_api": {"open": False}, "attributes": attributes(True)},
                "upserts": changes,
            },
        )
        workers = {ann: "ann", bob: "bob"}
        book = Decisions(
            namespace,
            "main",
            "usr:admin",
            writer,
            {worker: client for client, worker in workers.items()},
            {("_api", "rejected")},
        )
        scope = Scope("main", revert, [NEW], [name], [])
        source = writer.fetch(namespace, {"source_id": "_api", "root_id": "rejected"})
        record = source["documents"][0]["records"][0]
        start = record["text"].index(rejected)
        review = Review(
            scope,
            "decision",
            "confirmed_outcome",
            "2026-01-06",
            [
                {
                    "source_id": "_api",
                    "root_id": "rejected",
                    "window": {
                        "record_id": record["record_id"],
                        "revision": record["revision"],
                        "start": start,
                        "end": start + len(rejected),
                    },
                }
            ],
            "A blind retry can charge twice.",
            "The retry has an idempotency key.",
        )
        book.promote("retry", review, scope, audience=["ann", "bob"], approved=True)

        def publication() -> str:
            return ann.query(
                namespace, {"order": "updated_at", "limit": 1, "consistency": "strong"}
            )["metadata"]["publication_id"]

        pin = SimpleNamespace(
            publication=publication(), blobs={(PROJECT, NEW): data}, revisions={PROJECT: revert}
        )
        original = lookup(ann, symbol_name=name)
        assert original["decision"]["passages"] == [rejected]
        writer.write(namespace, {"deletes": ["deleted/experiment"]})
        assert lookup(ann, symbol_name=name) == {"state": "changed", "timeline": []}
        pin.publication = publication()
        assert lookup(ann, symbol_name=name) == original
        before = lookup(ann)
        writer.write(namespace, {"upserts": [incident]})
        pin.publication = publication()
        assert lookup(ann, symbol_name=name) == original
        assert lookup(ann, symbol_name="unknown") == {"state": "missing", "timeline": []}
        pin.revisions[PROJECT] = "0" * 40
        assert lookup(ann, symbol_name=name)["decision"] is None
        pin.revisions[PROJECT] = revert
        answer = lookup(ann)
        assert original["timeline"] == answer["timeline"]
        assert answer == before
        assert "INC-782" not in str(answer) and "private outage" not in str(answer)
        assert answer["unavailable_sources"] == ["code"]
        assert answer["history_gaps"] == ["checks", "code", "incidents"]
        assert "Cause unknown" in answer["uncertainty"]
        assert not any(e["candidate_first_bad"] for e in answer["timeline"])
        assert "failure" not in str(answer)
        full = lookup(bob)
        assert full["history_gaps"] == ["code"]
        by_name = lookup(bob, symbol_name=name)
        assert by_name["timeline"] == full["timeline"]
        assert by_name["definition"]["path"] == NEW
        assert by_name["definition"]["revision"] == revert
        assert by_name["decision"]["review"]["reason"] == review.reason
        assert by_name["decision"]["passages"] == [rejected]
        evidence = {e["root_id"]: e for e in by_name["timeline"]}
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
            assert event["evidence_ref"].startswith("v1.")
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

        def reopen(binary: Path, key: str, *roots: str) -> list[dict[str, str]]:
            return context(
                binary,
                deployment.reader_url,
                namespace,
                key,
                evidence_refs=[evidence[root]["evidence_ref"] for root in roots],
            )

        unavailable = {"status": "unavailable"}
        for binary in BINARIES:
            print(f"code_history CLI {binary}", file=sys.stderr)
            for key in (deployment.read_key, deployment.bob_key):
                closed, inline, private, check = reopen(
                    binary, key, "rejected", "inline", "INC-782", "failure"
                )
                assert closed["text"] == record["text"]
                assert inline["text"] == evidence["inline"]["text"]
                if key == deployment.read_key:
                    assert private == check == unavailable
                else:
                    assert private["text"] == incident["text"]
                    assert json.loads(check["text"])["text"] == "Double charge"
            (page,) = reopen(binary, deployment.read_key, "retry")
            raw = ""
            while page["status"] == "ok":
                raw += page["text"]
                if not page.get("next_cursor"):
                    break
                (page,) = context(
                    binary,
                    deployment.reader_url,
                    namespace,
                    deployment.read_key,
                    cursor=page["next_cursor"],
                )
            assert page["status"] == "ok" and json.loads(raw)["text"] == retry

        writer.write(namespace, {"patches": [{"id": "rejected", "readers": ["usr:ann"]}]})
        pin.publication = publication()
        revoked = lookup(bob, symbol_name=name)
        assert revoked["decision"] is None and rejected not in str(revoked)
        assert lookup(ann, symbol_name=name)["decision"] == original["decision"]
        for binary in BINARIES:
            assert reopen(binary, deployment.bob_key, "rejected") == [unavailable]
            assert reopen(binary, deployment.read_key, "rejected")[0]["text"] == record["text"]
        assert "rejected" not in str(lookup(bob))
        assert rejected in str(lookup(ann))
        no_checks = lookup(bob, dict(SETTINGS, checks=False))
        assert "private outage" in str(no_checks)
        assert not any(e["candidate_first_bad"] for e in no_checks["timeline"])
        writer.write(namespace, {"patches": [{"id": handler["id"], "readers": ["usr:bob"]}]})
        pin.publication = publication()
        assert lookup(ann, symbol_name=name) == {"state": "missing", "timeline": []}
        assert rejected in str(lookup(ann))
        tickets = [row(f"extra-{i}", "github-issue", 9, NEW) for i in range(6)]
        public = snapshot("public", "incident", 9, revert, "resolved", "Test notice")
        split = two_records("split", "incident", 9, public["text"], "extra data")
        writer.write(namespace, {"upserts": [*tickets, split]})
        assert lookup(ann, {"incidents": True})["timeline"] == []
        capped = lookup(ann, {"issues": True})
        assert len(capped["timeline"]) == 5 and "issues" in capped["history_gaps"]


def test_regression_window(deployment: Deployment, tmp_path: Path) -> None:
    namespace = fresh_namespace()
    repo = tmp_path / "frozen git"
    frozen = regression_fixture.freeze(repo)
    request = frozen["request"]
    assert request["good"] == "1cfaffaa1ea02c65ace427ac743b0f8f83118c90"
    assert request["bad"] == "5f2a14c9185739a36ebe9440b02d8c56799ffb64"
    native = subprocess.check_output(
        ["git", "-C", repo, "rev-list", "--first-parent", "main~4..main"], text=True
    ).splitlines()
    bad, undo, move, retry = native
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
        writer.write(
            namespace,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": frozen["rows"],
            },
        )

        def publication() -> str:
            return ann.query(
                namespace, {"order": "updated_at", "limit": 1, "consistency": "strong"}
            )["metadata"]["publication_id"]

        pin = publication()

        def run(reader: Client, settings: dict[str, object] = SETTINGS, **changes: str) -> Any:
            return history.regression(
                reader, namespace, settings=settings, publication=pin, **(request | changes)
            )

        result = run(bob)
        assert [edge["commit"] for edge in result["ancestry"]] == [*native, request["good"]]
        assert result["history_gaps"] == [] and "Cause unknown" in result["uncertainty"]
        items = result["bisect_candidates"]
        assert [item["pr"] for item in items] == [3, 4, 6, 5]
        assert {item["commit"] for item in items} == set(native)
        original, rename, picked, reverted = items
        assert original["path"] == regression_fixture.OLD and rename["path"] == request["path"]
        assert original["reverted_by"] == undo and reverted["reverts"] == retry
        assert picked["cherry_pick_of"] == retry and picked["first_build"] is None
        first = original["first_build"]
        assert first["build"] == "v4" and first["commit"] == move
        assert first["kind"] == "carrier" and rename["first_build"]["kind"] == "named"
        assert reverted["first_build"]["build"] == "v5"
        refs = [
            original["review_ref"],
            first["evidence_ref"],
            result["ancestry"][2]["evidence_ref"],
        ]
        reopened = context(
            FULL, deployment.reader_url, namespace, deployment.bob_key, evidence_refs=refs
        )
        review, build, edge = [json.loads(row["text"]) for row in reopened]
        assert review["pr"] == 3 and build["build"] == "v4" and edge["parent"] == retry
        for changes in (dict(good=bad), dict(bad=request["good"], good=bad), dict(good="a" * 40)):
            assert run(bob, **changes)["bisect_candidates"] == []
        assert run(bob, dict(SETTINGS, history_depth=0))["bisect_candidates"] == []
        assert run(bob, dict(SETTINGS, pull_requests=False))["bisect_candidates"] == []
        no_ci = run(bob, dict(SETTINGS, checks=False))
        assert no_ci["history_gaps"] == ["checks"] and len(no_ci["bisect_candidates"]) == 4
        assert all(item["first_build"] is None for item in no_ci["bisect_candidates"])

        writer.write(
            namespace,
            {
                "patches": [
                    {"id": key, "readers": ["usr:ann"]}
                    for key in ("pr-4", "carrier", "later", "direct")
                ]
            },
        )
        stale = run(bob)
        assert not stale["bisect_candidates"] and "publication" in stale["history_gaps"]
        pin = publication()
        assert run(ann) == result
        denied = run(bob)
        assert {item["pr"] for item in denied["bisect_candidates"]} == {3, 5, 6}
        assert all(item["first_build"] is None for item in denied["bisect_candidates"])
        assert all(key not in str(denied) for key in (rename["review_ref"], first["evidence_ref"]))
        assert (
            context(
                FULL,
                deployment.reader_url,
                namespace,
                deployment.bob_key,
                evidence_refs=[rename["review_ref"], first["evidence_ref"]],
            )
            == [{"status": "unavailable"}] * 2
        )

        # A run naming the exact SHA on a different branch cannot win.
        other = snapshot(
            "carrier",
            "check",
            5,
            move,
            "built",
            "Package",
            branch="stable",
            path=request["path"],
            build="v4",
        )
        writer.write(namespace, {"upserts": [other]})
        pin = publication()
        after = run(ann)["bisect_candidates"]
        assert after[0]["first_build"]["build"] == "v5"
        writer.write(namespace, {"deletes": ["move"]})
        pin = publication()
        missing = run(ann)
        assert not missing["bisect_candidates"] and "commits" in missing["history_gaps"]
