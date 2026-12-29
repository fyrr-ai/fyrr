"""Replay a review group through a closed namespace and two real reader identities."""

import json
import os
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument, FetchOutput, FetchRequest

from .conftest import ROOT, WRITE_TIMEOUT
from .test_factory_memory_proofs import NS, config, serve

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]
from memory_review import Journal  # type: ignore[import-not-found]

sys.path.pop(0)


def cite(owner: Client, namespace: str, root: str) -> FetchDocument:
    page = owner.fetch(namespace, {"source_id": "_api", "root_id": root, "consistency": "strong"})
    row = page["documents"][0]["records"][0]
    return {
        "source_id": "_api",
        "root_id": root,
        "window": {
            "record_id": row["record_id"],
            "revision": row["revision"],
            "start": 0,
            "end": len(row["text"]),
        },
    }


def review_config(root: Path, name: str, reader: str, writer: str) -> Path:
    path = config(root, name, reader, writer)
    # Only explicit test writes may advance the publication during a review.
    path.write_text(
        path.read_text().replace('namespace_prefix = "source-"', f'namespace_prefix = "{NS}"')
        + f"""
[writer.serve]
maintenance = false
[[identity.api_keys]]
name = "ann"
key = {{ env = "ANN_KEY" }}
namespace_prefix = "{NS}"
readers = ["usr:ann"]
"""
    )
    return path


@pytest.fixture
def review_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, str, str]:
    for name in ("HASH_KEY", "ENC_KEY", "OPERATOR"):
        monkeypatch.setenv(name, secrets.token_hex(32))
    for name in ("RUNNER_KEY", "WORKER_KEY", "ANN_KEY"):
        monkeypatch.setenv(name, "fyrr_key_" + secrets.token_hex(32))
    with socket.socket() as first, socket.socket() as second:
        for sock in (first, second):
            sock.bind(("127.0.0.1", 0))
        reader, writer = (f"127.0.0.1:{sock.getsockname()[1]}" for sock in (first, second))
    live = review_config(tmp_path, "live", reader, writer)
    subprocess.run(["fyrr", "--config", live, "writer", "keys"], check=True, timeout=90)
    return live, reader, writer


def test_memory_review(review_store: tuple[Path, str, str], tmp_path: Path) -> None:
    live, reader, writer = review_store
    # Keep the guide fixture's reader allowance for the 50-contributor replay.
    live.write_text(
        live.read_text().replace("[reader.http]", "[reader.http]\nuser_requests_per_minute = 10000")
    )
    namespace = NS
    reads: list[str] = []
    offline = False
    interleave = 0

    class Reader(Client):
        def fetch(self, namespace: str, request: FetchRequest) -> FetchOutput:
            nonlocal interleave
            page = super().fetch(namespace, request)
            if offline and self is bob:
                raise httpx.ReadTimeout("Lost the reader response")
            reads.append(request.get("root_id") or "")
            if interleave:
                interleave -= 1
                if interleave == 0:
                    owner.write(
                        namespace,
                        {"upserts": [{"id": uuid4().hex, "text": "Other work", "readers": team}]},
                    )
            return page

    with (
        serve(live, "writer", writer),
        Reader(
            f"http://{reader}",
            f"http://{writer}",
            api_key=os.environ["RUNNER_KEY"],
            timeout=WRITE_TIMEOUT,
            max_retries=0,
        ) as owner,
        Reader(f"http://{reader}", api_key=os.environ["ANN_KEY"], max_retries=0) as ann,
        Reader(f"http://{reader}", api_key=os.environ["WORKER_KEY"], max_retries=0) as bob,
        ExitStack() as services,
    ):
        team = ["usr:runner", "usr:ann", "usr:bob"]
        owner.write(
            namespace,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": "guide", "text": "Opakuj s klíčem 📦", "readers": team},
                    {"id": "check", "text": "Retry only with a key", "readers": team},
                    {"id": "branch", "text": "Klíč nestačí", "readers": team[:2]},
                ],
            },
        )

        services.enter_context(serve(live, "reader", reader))
        guide, check, branch = (cite(owner, namespace, r) for r in ("guide", "check", "branch"))
        book = Decisions(
            namespace,
            "main",
            team[0],
            owner,
            {"ann": ann, "bob": bob},
            {("_api", name) for name in ("guide", "check", "branch")},
        )
        now = 100
        journal = Journal(book, tmp_path / "soukromý přehled.sqlite", lambda: now)
        topic = "retry"
        window = (["ann", "bob"], 90, 300)
        main = Scope("main", "abc", ["košík.py"], [], ["retry"])
        rule = Review(
            main,
            "constraint",
            "confirmed_outcome",
            "2026-12-24",
            [guide],
            "Opakuj s klíčem",
            "When deduplication changes",
        )
        with pytest.raises(ValueError, match="invalid_request"):
            journal.submit(topic, "", "save", rule, *window)
        for i in range(50):
            source = replace(rule, evidence_refs=[guide if i % 2 == 0 else check])
            key, version = journal.submit(topic, str(i), "save", source, *window)
        now += 1
        for token in ("save", "repeat"):
            assert journal.submit(topic, "0", token, rule, *window) == (key, 50)
        with pytest.raises(ValueError, match="stale_edit"):
            journal.submit(topic, "0", "save", source, *window)
        assert not journal.view(topic, "ann", current=main)
        reads.clear()
        version = journal.review(topic, key, version, "confirm", current=main)
        assert len(reads) == 6  # Owner and both readers for each independent bundle.
        reads.clear()
        facts = journal.view(topic, "ann", current=main, query="KLÍČ")
        assert len(reads) == 4  # Two approvals and their evidence.
        assert list(facts) == [key]
        supports = facts[key].supports
        assert len(supports) == 50 and {s.author for s in supports} == set(map(str, range(50)))
        assert all((s.recorded_at, s.valid_from, s.valid_until) == (100, 90, 300) for s in supports)
        assert [s.evidence.review.evidence_refs for s in supports] == [[guide], [check]] * 25

        private = replace(rule, reason="Wait", evidence_refs=[branch])
        left = journal.submit("pair", "a", "left", private, ["ann"], 90, 300)
        journal.review("pair", *left, "confirm", current=main)
        right = journal.submit(
            "pair", "b", "right", rule, *window, relation="contradiction", target=left[0]
        )
        journal.review("pair", *right, "confirm", current=main)
        public = journal.view("pair", "bob", current=main)
        assert list(public) == [right[0]] and not public[right[0]].related
        assert not journal.view("pair", "ann", current=main)
        # Publish inside a lookup and between two complete findings.
        for position, scope in ((1, main), (2, None)):
            interleave = position
            assert not journal.view("pair", "ann", current=scope)
            assert not interleave
        assert not journal.view("pair", "ann", current=main)
        owner.write(namespace, {"patches": [{"id": "branch", "readers": team[:1]}]})
        assert journal.view("pair", "ann", current=main) == public
        owner.write(namespace, {"patches": [{"id": "branch", "readers": team[:2]}]})
        reads.clear()
        assert not journal.view("pair", "ann", current=main)
        approval = reads[0].removeprefix("review/")
        book.promote(approval, rule, main, audience=["ann"], approved=True)
        assert not journal.inspect("pair", left[0], book.owner_id).reviewed
        book.withdraw(approval)
        assert journal.view("pair", "ann", current=main) == public
        assert not journal.inspect("pair", left[0], book.owner_id).reviewed

        topic = "citations"
        roots = [f"long-{i}" for i in range(5)]
        owner.write(
            namespace,
            {"upserts": [{"id": r, "text": "x" * 13200, "readers": team} for r in roots]},
        )
        book.authoritative.update(("_api", r) for r in roots)
        oversized = [cite(owner, namespace, root) for root in roots]
        assert owner.fetch(namespace, {"documents": oversized, "consistency": "strong"})[
            "next_cursor"
        ]
        past_end = cite(owner, namespace, "guide")
        assert past_end["window"]
        context: FetchDocument = {**guide, "window": {**past_end["window"], "context": 1}}
        malformed: FetchDocument = {
            **guide,
            "window": {**past_end["window"], "record_id": "\ud800"},
        }
        unbounded: FetchDocument = {
            **guide,
            "window": {**past_end["window"], "end": float("inf")},  # type: ignore[typeddict-item]
        }
        past_end["window"]["end"] = 500
        for invalid in ([check, check], [context], [malformed], [unbounded]):
            with pytest.raises(ValueError, match="invalid_request"):
                journal.submit(
                    topic, "a", "duplicate", replace(rule, evidence_refs=invalid), *window
                )
        safe, v = journal.submit(topic, "a", "duplicate", rule, ["ann"], 90, 300)
        assert not journal.view(topic, "bob")
        journal.review(topic, safe, v, "confirm", current=main)
        baseline = journal.view(topic, "ann")
        for name, refs in (("paged", oversized), ("short", [check, past_end]), ("legacy", [guide])):
            bad = replace(rule, reason=name, evidence_refs=refs)
            receipt = journal.submit(topic, "b", name, bad, *window)
            if name == "legacy":
                # Simulate an external citation saved before ID validation.
                with closing(sqlite3.connect(journal.database)) as db, db:
                    db.execute(
                        "UPDATE history SET data=replace(data,?,?) WHERE id=?",
                        (json.dumps(guide), json.dumps(malformed), receipt[0]),
                    )
            journal = replace(journal)
            assert journal.view(topic, "ann") == baseline
            with pytest.raises(ValueError, match="original sources"):
                journal.review(topic, *receipt, "confirm", current=main)
            inspection = journal.inspect(topic, receipt[0], book.owner_id)
            assert not inspection.pending and not inspection.reviewed
            journal.review(topic, receipt[0], inspection.version, "withdraw")
            if name != "legacy":
                journal.submit(topic, "c", name, replace(rule, evidence_refs=refs), *window)
        journal = replace(journal)
        inspection = journal.inspect(topic, safe, book.owner_id)
        assert inspection.reviewed == baseline[safe].supports and not inspection.pending
        v = journal.review(topic, safe, inspection.version, "confirm", current=main)
        v = journal.review(topic, safe, v, "amend", current=main, amendment="Once")
        assert [s.author for s in journal.view(topic, "ann")[safe].supports] == ["a"]
        closed = journal.review(topic, safe, v, "withdraw")
        with pytest.raises(ValueError, match="stale_edit"):
            journal.review(topic, safe, closed, "confirm", current=main)

        topic = "retry"
        narrow = replace(main, symbols=["send"])
        exception = replace(
            rule,
            scope=narrow,
            kind="counterexample",
            reason="Never retry send",
            evidence_refs=[guide, check],
        )
        edge = journal.submit(
            topic, "owner", "exception", exception, *window, relation="narrower_scope", target=key
        )
        journal.review(topic, *edge, "confirm", current=narrow)
        now += 1
        model = replace(exception, claim="inference", reason="Always retry send")
        for i in range(3):
            suggestion = journal.submit(
                topic, f"model{i}", "suggest", model, *window, relation="refinement", target=edge[0]
            )
        group = journal.view(topic, "ann")
        assert group[edge[0]].related == {key: "narrower_scope"}
        assert group[suggestion[0]].related == {edge[0]: "refinement"}
        assert journal.view(topic, "ann", current=narrow) == {edge[0]: group[edge[0]]}
        assert group[edge[0]].summary == exception.reason

        before = journal.view(topic, "bob")
        other = replace(
            rule,
            scope=replace(main, branch="oprava/žluť", revision="def"),
            reason="No retries",
            evidence_refs=[branch],
        )
        conflict = journal.submit(
            topic, "worker", "report", other, *window, relation="contradiction", target=key
        )
        both = journal.view(topic, "ann")
        assert both[conflict[0]].related == {key: "contradiction"}
        assert both[conflict[0]].uncertain and both[key].uncertain
        assert both[conflict[0]].supports[0].evidence.passages == ["Klíč nestačí"]
        assert not journal.view(topic, "ann", current=main, query="klíč")
        assert journal.view(topic, "bob") == before
        assert journal.view(topic, "bob", current=main) == {key: before[key]}
        journal.review(topic, *conflict, "reject")
        assert conflict[0] not in journal.view(topic, "ann")

        def pin() -> int | str:
            try:
                result: int = journal.review(topic, key, version, "pin")
                return result
            except ValueError as error:
                return str(error)

        with ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(lambda _: pin(), range(2)))
        assert set(outcomes) == {version + 1, "stale_edit"}
        pinned = now
        now += 1
        version = journal.review(topic, key, version + 1, "unpin")
        assert not journal.view(topic, "ann")[key].pinned
        version = journal.review(
            topic, key, version, "amend", current=main, amendment="Reuse the key"
        )
        assert journal.view(topic, "ann", current=main)[key].summary == "Reuse the key"
        assert not journal.view(topic, "ann", current=main, query="klíč")

        updated = replace(main, revision="xyz")
        successor = replace(rule, scope=updated, evidence_refs=[check])
        new, v = journal.submit(
            topic, "0", "new", successor, *window, relation="replacement", target=key
        )
        with pytest.raises(ValueError, match="default branch"):
            journal.review(topic, new, v, "confirm", current=main)
        v = journal.review(topic, new, v, "confirm", current=updated)
        assert journal.view(topic, "ann")[new].related == {key: "replacement"}
        journal.submit("pending", "p", "one", rule, *window)
        pair = journal.submit("pending", "p", "two", source, *window)
        owner.write(namespace, {"patches": [{"id": "guide", "readers": team[:2]}]})
        offline = True
        with pytest.raises(httpx.ReadTimeout):
            journal.review("pending", *pair, "confirm", current=main)
        offline = False
        interleave = 1
        with pytest.raises(RuntimeError, match="publication"):
            journal.review("pending", *pair, "confirm", current=main)
        owner.write(namespace, {"patches": [{"id": "check", "readers": team[:2]}]})
        with pytest.raises(ValueError, match="original sources"):
            journal.review("pending", *pair, "confirm", current=main)
        owner.write(namespace, {"patches": [{"id": "check", "readers": team}]})
        journal.review("pending", *pair, "confirm", current=main)
        assert [
            s.evidence.review.evidence_refs
            for s in journal.view("pending", "ann")[pair[0]].supports
        ] == [[check]]
        version = journal.review(
            topic, key, version, "amend", current=main, amendment="Use one key"
        )
        assert len(journal.view(topic, "ann")[key].supports) == 25
        book.authoritative.remove(("_api", "guide"))
        version = journal.review(topic, key, version, "confirm", current=main)
        book.authoritative.add(("_api", "guide"))
        owner.write(namespace, {"patches": [{"id": "guide", "readers": team[:1]}]})
        assert not journal.view(topic, "ann", current=narrow)
        assert len(journal.view(topic, "ann", current=main)[key].supports) == 25
        journal.review(topic, key, version, "supersede")
        journal = replace(journal)
        assert not journal.view(topic, "ann", current=main)
        assert journal.view(topic, "ann", current=updated)[new].summary == rule.reason
        past = journal.view(topic, "ann", as_of=pinned)
        assert edge[0] not in past and past[key].pinned and past[key].summary == rule.reason
        assert len(past[key].supports) == 25
        for support in past[key].supports:
            assert support.evidence.review.scope == main
            assert support.evidence.review.evidence_refs == [check]
            assert support.evidence.passages == ["Retry only with a key"]
        approved = journal.view(topic, "ann")
        journal.submit(
            topic, "late", "extra", successor, *window, relation="replacement", target=key
        )
        journal = replace(journal)
        assert journal.view(topic, "ann") == approved
        with pytest.raises(ValueError, match="stale_edit"):
            journal.review(topic, new, v, "withdraw")
        with pytest.raises(PermissionError):
            journal.inspect(topic, new, "ann")
        inspection = journal.inspect(topic, new, book.owner_id)
        assert inspection.version == v + 1
        assert [s.author for s in inspection.reviewed] == ["0"]
        assert [s.author for s in inspection.pending] == ["late"]
        journal.review(topic, new, inspection.version, "withdraw")
        journal = replace(journal)
        with pytest.raises(ValueError, match="stale_edit"):
            journal.submit(
                topic, "0", "late", successor, *window, relation="replacement", target=key
            )
        assert not journal.view(topic, "ann", current=updated)
        retry = replace(rule, scope=replace(main, revision="valid"), evidence_refs=[check])
        valid, _ = journal.submit(topic, "0", "late", retry, *window)
        assert valid in journal.view(topic, "ann")
        changed = {"id": "check", "text": "Retry policy changed", "readers": team}
        owner.write(namespace, {"upserts": [changed]})
        assert not journal.view(topic, "ann", as_of=pinned)
        revised = replace(retry, evidence_refs=[cite(owner, namespace, "check")])
        assert journal.submit(topic, "0", "changed", revised, *window) == (valid, 2)
        journal.review(topic, valid, 2, "confirm", current=retry.scope)
        assert len(journal.view(topic, "ann", current=retry.scope)[valid].supports) == 1
        journal = replace(journal)
        assert not journal.view(topic, "ann", current=main)
        with pytest.raises(ValueError, match="original sources"):
            journal.review("pending", pair[0], pair[1] + 1, "amend", current=main, amendment="New")
        journal.submit(topic, "1", "another", revised, *window)
        journal = replace(journal)
        recovered = journal.inspect(topic, valid, book.owner_id)
        journal.review(topic, valid, recovered.version, "confirm", current=retry.scope)
        now = 299
        merged = replace(journal).view(topic, "ann", current=retry.scope)
        assert [s.author for s in merged[valid].supports] == ["0", "1"]
        for deadline in (300, 301):
            now = deadline
            assert not replace(journal).view(topic, "ann")
        large = replace(revised, scope=main, reason="📦" * 4100)
        receipt = journal.submit(topic, "0", "large", large, ["ann"], 300, 400)
        with pytest.raises(ValueError, match="Shorten"):
            journal.review(topic, *receipt, "confirm", current=main)


def reader_binaries() -> list[Path | None]:
    if configured := os.environ.get("FYRR_READER_BIN"):
        binary = Path(configured)
        if not binary.is_file():
            raise ValueError("FYRR_READER_BIN must point to a file")
        return [None, binary.resolve()]
    full = Path(shutil.which("fyrr") or "fyrr")
    sibling = full.parent.parent / "reader/fyrr"
    if full.parent.name == "full" and sibling.is_file():
        return [None, sibling.resolve()]
    return [None]


@pytest.mark.parametrize("binary", reader_binaries(), ids=lambda b: "reader" if b else "full")
def test_review_restore(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    binary: Path | None,
    review_store: tuple[Path, str, str],
) -> None:
    live, reader, writer = review_store
    backup = review_config(tmp_path, "backup", reader, writer)
    restored = review_config(tmp_path, "restored", reader, writer)
    full = shutil.which("fyrr")
    assert full
    if binary:
        (tmp_path / "fyrr").symlink_to(binary)

    @contextmanager
    def reading(path: Path) -> Iterator[None]:
        with monkeypatch.context() as env:
            if binary:
                env.setenv("PATH", str(tmp_path), prepend=os.pathsep)
            with serve(path, "reader", reader):
                yield

    def command(path: Path, *args: str) -> None:
        subprocess.run([full, "--config", path, "writer", *args], check=True, timeout=90)

    calls: Counter[str] = Counter()

    class Count(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            response = super().handle_request(request)
            calls[request.url.path.rsplit("/", 1)[-1]] += 1
            assert response.status_code != 429
            return response

    def client(key: str) -> Client:
        return Client(
            f"http://{reader}",
            f"http://{writer}" if key == "RUNNER_KEY" else None,
            api_key=os.environ[key],
            timeout=WRITE_TIMEOUT,
            transport=Count(),
            max_retries=0,
        )

    database = tmp_path / "živý deník.sqlite"
    saved = tmp_path / "backup.sqlite"

    def snapshot() -> None:
        with closing(sqlite3.connect(database)) as source, closing(sqlite3.connect(saved)) as dest:
            source.backup(dest)

    with client("RUNNER_KEY") as owner, client("ANN_KEY") as ann, client("WORKER_KEY") as bob:
        team = ["usr:runner", "usr:ann", "usr:bob"]
        roots = ["guide", "check", "log"]
        book = Decisions(
            NS, "main", team[0], owner, {"ann": ann, "bob": bob}, {("_api", root) for root in roots}
        )
        now = 100
        topic = "opakování"
        scope = Scope("main", "abc", ["košík.py"], [], ["retry"])
        window = (["ann", "bob"], 90, 300)
        revoke = {"id": "check", "readers": team[:2]}
        with serve(live, "writer", writer):
            owner.write(
                NS,
                {
                    "upserts": [
                        {"id": root, "text": "Klíč 📦 " + root, "readers": team} for root in roots
                    ]
                },
            )
            with reading(live):
                guide, check, log = (cite(owner, NS, root) for root in roots)
                rule = Review(
                    scope,
                    "constraint",
                    "confirmed_outcome",
                    "2026-12-24",
                    [guide],
                    "Opakuj",
                    "When retries change",
                )
                journal = Journal(book, database, lambda: now)
                old, v = journal.submit(topic, "a", "old", rule, *window)
                v = journal.review(topic, old, v, "confirm", current=scope)
                withdrawn = replace(rule, reason="Wait")
                gone, w = journal.submit(topic, "b", "gone", withdrawn, *window)
                w = journal.review(topic, gone, w, "confirm", current=scope)
                edited, e = journal.submit("edit", "a", "edit", rule, *window)
                e = journal.review("edit", edited, e, "confirm", current=scope)
                for author, ref, end in (("x", log, 200), ("y", check, 300), ("z", guide, 300)):
                    successor = replace(rule, reason="Použij klíč", evidence_refs=[ref])
                    key, n = journal.submit(
                        topic,
                        author,
                        "new",
                        successor,
                        window[0],
                        90,
                        end,
                        relation="replacement",
                        target=old,
                    )
                n = journal.review(topic, key, n, "confirm", current=scope)
                hidden, h = journal.submit(
                    topic,
                    "a",
                    "private",
                    replace(rule, reason="Stop"),
                    ["ann"],
                    90,
                    200,
                    relation="contradiction",
                    target=key,
                )
                journal.review(topic, hidden, h, "confirm", current=scope)
                before = journal.view(topic, "bob")
                assert set(before) == {old, gone, key}
                assert before[key].related == {old: "replacement"}
                assert journal.view(topic, "ann")[key].uncertain
                snapshot()
                command(live, "namespace", "copy", "--to-config", str(backup))
                now = 150
                journal.review(topic, old, v, "supersede")
                journal.review(topic, gone, w, "withdraw")
                n = journal.review(topic, key, n, "pin")
                e = journal.review("edit", edited, e, "amend", current=scope, amendment="Jednou")
                owner.write(NS, {"patches": [revoke]})

        expected = replace(before[key], pinned=True, related={})
        assert [s.evidence.review.evidence_refs for s in expected.supports] == [
            [log],
            [check],
            [guide],
        ]

        def verify(journal: Journal) -> None:
            writes = calls["documents"]
            for author, token, claim, closed, version in (
                ("a", "old", rule, old, v),
                ("b", "gone", withdrawn, gone, w),
            ):
                for retry, submitted in (
                    (token, claim),
                    ("resent", replace(claim, reviewed_on="2026-12-01")),
                ):
                    with pytest.raises(ValueError, match="stale_edit"):
                        journal.submit(topic, author, retry, submitted, *window)
                receipt = journal.inspect(topic, closed, book.owner_id)
                assert (
                    receipt.version == version + 1 and not receipt.pending and not receipt.reviewed
                )
            assert journal.submit(
                topic, "z", "new", successor, *window, relation="replacement", target=old
            ) == (key, n)
            with pytest.raises(ValueError, match="stale_edit"):
                journal.review(topic, key, n - 1, "unpin")
            x, y, z = expected.supports
            active = [x, y, z] if now < 200 else [y, z]
            receipt = journal.inspect(topic, key, book.owner_id)
            assert receipt.version == n and receipt.reviewed == active and not receipt.pending
            public = {key: replace(expected, supports=[s for s in active if s != y])}
            assert journal.view(topic, "bob") == public
            assert journal.view(topic, "bob", current=scope, query="KLÍČ") == public
            if now < 200:
                assert journal.view(topic, "ann")[key].uncertain
                assert not journal.view(topic, "ann", current=scope)
            else:
                assert journal.view(topic, "ann") == {key: replace(expected, supports=active)}
                assert not journal.inspect(topic, hidden, book.owner_id).reviewed
            assert calls["documents"] == writes

        # No writer or new publication at the deadline.
        with reading(live):
            for deadline in (199, 200):
                now = deadline
                verify(replace(journal))
            amended = journal.view("edit", "bob", current=scope)
            assert amended[edited].summary == "Jednou"

        command(backup, "namespace", "copy", "--to-config", str(restored))
        command(restored, "keys")
        # A stale SQLite backup predates both closures. Restore the current independent
        # journal over it and reconcile source grants before reconnecting workers.
        with closing(sqlite3.connect(saved)) as db:
            assert not db.execute(
                "SELECT 1 FROM history WHERE action IN ('supersede','withdraw')"
            ).fetchone()
        snapshot()
        now = 201
        with serve(restored, "writer", writer):
            owner.write(NS, {"patches": [revoke]})
            with reading(restored):
                journal = Journal(book, saved, lambda: now)
                assert {old, gone} <= journal.view(topic, "bob", as_of=100).keys()
                verify(journal)
                assert not journal.view("edit", "bob")
                assert journal.inspect("edit", edited, book.owner_id).version == e
                journal.review("edit", edited, e, "amend", current=scope, amendment="Jednou")

        with reading(restored):
            journal = Journal(book, saved, lambda: now)
            verify(journal)
            assert journal.view("edit", "bob", current=scope) == {
                edited: replace(amended[edited], approved_at=now)
            }
            log_path = restored.with_suffix(".reader.jsonl")
            for operation in ("view", "inspect"):
                start = log_path.read_bytes().count(b"\n")
                before_reads = calls["fetch"]
                if operation == "view":
                    assert journal.view(topic, "bob")[key].pinned
                else:
                    assert journal.inspect(topic, key, book.owner_id).version == n
                storage = log_path.read_bytes().count(b"\n") - start
                assert calls["fetch"] - before_reads == 4 and storage > 0
                print(
                    operation, "warm HTTP and storage reads", calls["fetch"] - before_reads, storage
                )
            now = 300
            assert not journal.view(topic, "ann") and not journal.view("edit", "bob")
            assert not journal.inspect(topic, key, book.owner_id).reviewed
        methods = Counter(
            json.loads(line)["method"]
            for path in (live, restored)
            for line in path.with_suffix(".reader.jsonl").read_bytes().splitlines()
        )
        assert calls["documents"] and calls["fetch"]
        reads = {"GET", "HEAD", "LIST", "LIST_OFFSET", "LIST_DELIMITER"}
        assert methods and methods.keys() <= reads
        print("reader" if binary else "full", "HTTP", dict(calls), "reader storage", dict(methods))
