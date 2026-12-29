"""Replay a review group through a closed namespace and two real reader identities."""

import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument, FetchOutput, FetchRequest

from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]
from memory_review import Journal  # type: ignore[import-not-found]

sys.path.pop(0)


def test_memory_review(deployment: Deployment, tmp_path: Path) -> None:
    namespace = "memory-" + uuid4().hex[:12]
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
        Reader(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as owner,
        Reader(deployment.reader_url, api_key=deployment.read_key) as ann,
        Reader(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        team = ["usr:admin", "usr:ann", "usr:bob"]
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

        def cite(root: str) -> FetchDocument:
            page = owner.fetch(
                namespace, {"source_id": "_api", "root_id": root, "consistency": "strong"}
            )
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

        guide, check, branch = map(cite, ("guide", "check", "branch"))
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
        oversized = list(map(cite, roots))
        assert owner.fetch(namespace, {"documents": oversized, "consistency": "strong"})[
            "next_cursor"
        ]
        past_end = cite("guide")
        assert past_end["window"]
        context: FetchDocument = {**guide, "window": {**past_end["window"], "context": 1}}
        past_end["window"]["end"] = 500
        for invalid in ([check, check], [context]):
            with pytest.raises(ValueError, match="invalid_request"):
                journal.submit(
                    topic, "a", "duplicate", replace(rule, evidence_refs=invalid), *window
                )
        safe, v = journal.submit(topic, "a", "duplicate", rule, ["ann"], 90, 300)
        assert not journal.view(topic, "bob")
        journal.review(topic, safe, v, "confirm", current=main)
        baseline = journal.view(topic, "ann")
        for name, refs in (("paged", oversized), ("short", [check, past_end])):
            bad = replace(rule, reason=name, evidence_refs=refs)
            receipt = journal.submit(topic, "b", name, bad, *window)
            journal = replace(journal)
            assert journal.view(topic, "ann") == baseline
            with pytest.raises(ValueError, match="original sources"):
                journal.review(topic, *receipt, "confirm", current=main)
            inspection = journal.inspect(topic, receipt[0], book.owner_id)
            assert not inspection.pending and not inspection.reviewed
            journal.review(topic, receipt[0], inspection.version, "withdraw")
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
        revised = replace(retry, evidence_refs=[cite("check")])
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
