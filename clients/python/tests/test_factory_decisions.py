"""One stable topic across branch, review, source and access changes."""

import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument

from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory/decisions"))
from reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]

sys.path.pop(0)


def test_reviewed_decision(deployment: Deployment, tmp_path: Path) -> None:
    def git(*args: str) -> str:
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgSign=false",
                *args,
            ],
            cwd=tmp_path,
            text=True,
        ).strip()

    path = "žlutý soubor.py"

    def checkout() -> Scope:
        return Scope(
            git("branch", "--show-current"), git("rev-parse", "HEAD"), [path], ["send"], ["retry"]
        )

    git("init", "-q", "-b", "main")
    (tmp_path / path).write_text("def send(): return 1")
    git("add", path)
    git("commit", "-m", "Start")
    git("switch", "-qc", "experiment")
    (tmp_path / path).write_text("def send(): return 2")
    git("commit", "-am", "Try a retry")
    branch = checkout()

    namespace = "decisions-" + uuid4().hex[:12]
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as owner,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        team = ["usr:admin", "usr:ann", "usr:bob"]
        restricted = team[:2]
        topic = "retry"
        lesson = "Počkej na potvrzení 📦"
        owner.write(
            namespace,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": "task", "text": "Private experiment", "readers": team[:1]},
                    {"id": "guide", "text": "A. " + lesson + ".", "readers": team},
                    {"id": "check", "text": "Duplicate on retry", "readers": restricted},
                ],
            },
        )

        def cite(root: str, text: str) -> FetchDocument:
            page = owner.fetch(
                namespace,
                {
                    "source_id": "_api",
                    "root_id": root,
                    "consistency": "strong",
                },
            )
            record = page["documents"][0]["records"][0]
            start = record["text"].index(text)
            return {
                "source_id": "_api",
                "root_id": root,
                "window": {
                    "record_id": record["record_id"],
                    "revision": record["revision"],
                    "start": start,
                    "end": start + len(text),
                },
            }

        book = Decisions(
            namespace,
            "main",
            "usr:admin",
            owner,
            {"ann": ann, "bob": bob},
            {("_api", "guide"), ("_api", "check"), ("_api", "follow-up")},
        )
        guide = cite("guide", lesson)
        check = cite("check", "Duplicate on retry")
        proposal = Review(
            branch,
            "constraint",
            "proposal",
            "2026-12-24",
            [guide, check],
            "A retry can write twice.",
            "The writer deduplicates requests.",
        )

        def publish(review: Review, *, both: bool = False) -> None:
            book.promote(
                topic,
                review,
                checkout(),
                audience=["ann", "bob"] if both else ["ann"],
                approved=True,
            )

        def visible(client: Client, ref: FetchDocument) -> bool:
            return bool(
                client.fetch(namespace, {"documents": [ref], "consistency": "strong"})["documents"]
            )

        task = cite("task", "Private experiment")
        assert not visible(ann, task)
        # An explicit handoff to one collaborator, then repeated mentions.
        owner.write(namespace, {"patches": [{"id": "task", "readers": restricted}]})
        for _ in range(3):
            assert visible(ann, task) and not visible(bob, task)
            assert book.lookup(topic, "ann", branch) is None
        with pytest.raises(ValueError, match="default branch"):
            book.promote(topic, proposal, branch, audience=["ann"], approved=True)
        git("switch", "-q", "main")
        git("branch", "-D", "experiment")
        abandoned = checkout()
        git("cherry-pick", "-x", branch.revision)
        picked = checkout()
        git("revert", "--no-edit", "HEAD")
        git("merge", "--no-ff", "--no-edit", branch.revision)
        merged = checkout()
        for state in (abandoned, picked, merged):
            assert book.lookup(topic, "ann", state) is None
            with pytest.raises(ValueError, match="default branch"):
                book.promote(topic, proposal, state, audience=["ann"], approved=True)

        reviewed = replace(proposal, scope=merged, claim="confirmed_outcome")
        with pytest.raises(ValueError, match="default branch"):
            book.promote(topic, reviewed, merged, audience=["ann"], approved=False)
        with pytest.raises(ValueError, match="Cite"):
            replace(reviewed, evidence_refs=[])
        with pytest.raises(ValueError, match="Shorten"):
            publish(replace(reviewed, reason="📦" * 20000))
        with pytest.raises(ValueError, match="original sources"):
            publish(replace(reviewed, evidence_refs=[task]))
        with pytest.raises(ValueError, match="Narrow the audience"):
            publish(reviewed, both=True)
        assert book.lookup(topic, "ann", merged) is None
        assert not visible(bob, task)
        publish(reviewed)
        owner.write(namespace, {"deletes": ["task"]})
        assert not visible(ann, task)
        assert not visible(ann, {"source_id": "_api", "root_id": "review/" + topic})
        assert book.lookup(topic, "bob", merged) is None
        result = book.lookup(topic, "ann", merged)
        assert result and result.review == reviewed
        assert result.passages == [lesson, "Duplicate on retry"]

        publish(replace(proposal, scope=merged))
        result = book.lookup(topic, "ann", merged)
        assert result and result.review.claim == "proposal"
        git("revert", "--no-edit", "-m", "1", "HEAD")
        reverted = checkout()
        for changed in (
            branch,
            picked,
            reverted,
            replace(merged, paths=["moved.py"]),
            replace(merged, symbols=["retry_send"]),
            replace(merged, check_ids=["new"]),
        ):
            assert book.lookup(topic, "ann", changed) is None

        # A stale proposal cannot prevent review of a valid retry on the new revision.
        with pytest.raises(ValueError, match="default branch"):
            publish(reviewed)
        reviewed = replace(reviewed, scope=reverted)
        # A conflicting observation leaves both citations visible. A new review resolves it.
        update = {"id": "follow-up", "text": "Retry is safe", "readers": team}
        owner.write(namespace, {"upserts": [update]})
        follow_up = cite("follow-up", "Retry is safe")
        conflict = replace(
            reviewed,
            claim="inference",
            relation="conflict",
            evidence_refs=[guide, check, follow_up],
            reason="The check and the follow-up disagree.",
        )
        publish(conflict)
        result = book.lookup(topic, "ann", reverted)
        assert result and result.review == conflict and result.passages[-1] == "Retry is safe"
        corrected = replace(
            reviewed,
            relation="supersedes",
            kind="counterexample",
            evidence_refs=[follow_up, check],
            reason="The retry used the same key.",
            replace_when="The key changes.",
        )
        publish(corrected)
        result = book.lookup(topic, "ann", reverted)
        assert result and result.review == corrected
        owner.write(namespace, {"patches": [{"id": "check", "readers": team[:1]}]})
        assert visible(ann, follow_up) and not visible(ann, check)
        assert book.lookup(topic, "ann", reverted) is None

        # A separate, broader review cites only the maintained public explanation.
        broad = replace(corrected, evidence_refs=[follow_up], reason="See the public retry guide.")
        publish(broad)
        assert book.lookup(topic, "bob", reverted) is None
        publish(broad, both=True)
        for reader in ("ann", "bob"):
            result = book.lookup(topic, reader, reverted)
            assert result and result.passages == ["Retry is safe"]
        owner.write(namespace, {"upserts": [{**update, "text": "Recheck the key"}]})
        assert book.lookup(topic, "ann", reverted) is None
        with pytest.raises(ValueError, match="original sources"):
            publish(broad)
        revised = replace(broad, evidence_refs=[cite("follow-up", "Recheck the key")])
        publish(revised)
        assert book.lookup(topic, "ann", reverted)
        owner.write(namespace, {"deletes": ["follow-up"]})
        assert book.lookup(topic, "ann", reverted) is None
        publish(replace(reviewed, evidence_refs=[guide]))
        assert book.lookup(topic, "ann", reverted)
        book.withdraw(topic)
        assert book.lookup(topic, "ann", reverted) is None
