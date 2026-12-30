"""One stable topic across branch, review, source and access changes."""

import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from time import time
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument, WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_factory_refs import context

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_memory import replay  # type: ignore[import-not-found]
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]
from refs import factory_refs as refs  # type: ignore[import-not-found]
from task_memory import Job, TaskMemory  # type: ignore[import-not-found]

sys.path.pop(0)

FULL = Path(shutil.which("fyrr") or "fyrr")
BINARIES = replay.readers(FULL)


@pytest.fixture(params=BINARIES)
def deployment(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Deployment]:
    # Only explicit writes may advance the publication between review and evidence reads.
    with replay.deployment(FULL, request.param, tmp_path, "decisions") as instance:
        yield instance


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

    operations: list[str] = []

    class CountRequests(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            operations.append(request.url.path.rsplit("/", 1)[-1])
            response = super().handle_request(request)
            assert response.status_code != 429
            return response

    namespace = "decisions-" + uuid4().hex[:12]
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            transport=CountRequests(),
        ) as owner,
        Client(
            deployment.reader_url, api_key=deployment.read_key, transport=CountRequests()
        ) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key, transport=CountRequests()) as bob,
    ):
        team = ["usr:admin", "usr:ann", "usr:bob"]
        restricted = team[:2]
        topic = "retry"
        lesson = "Počkej na potvrzení 📦"
        original = "Duplicate on retry 📦"
        job = Job(
            "team",
            "org/repo",
            branch.branch,
            branch.revision,
            topic,
            "a1",
            "owner",
            int(time()) + 3600,
            ("ann",),
        )
        row: WriteRow = {
            "id": "check",
            "text": original,
            "readers": restricted,
            "task_key": topic,
            "project": job.repo,
            "active": True,
            "updated_at": "2026-12-24T00:00:00Z",
        }
        owner.write(
            namespace,
            {
                "settings": {
                    "write_api": {"open": False},
                    "attributes": {"task_key": "string", "active": "bool"},
                },
                "upserts": [
                    {"id": "guide", "text": "A. " + lesson + ".", "readers": team},
                    row,
                ],
            },
        )

        def cite(root: str, text: str, ns: str = namespace) -> FetchDocument:
            page = owner.fetch(
                ns,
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
            authoritative={("_api", "guide"), ("_api", "follow-up")},
            supporting={("_api", "check")},
        )

        def publish(review: Review, *, both: bool = False) -> None:
            book.promote(
                topic,
                review,
                checkout(),
                audience=["ann", "bob"] if both else ["ann"],
                approved=True,
            )

        def visible(client: Client, ref: FetchDocument, ns: str = namespace) -> bool:
            page = client.fetch(ns, {"documents": [ref], "consistency": "strong"})
            return bool(page["documents"]) and not page["document_changed"]

        # Each checkout gets a fresh lookup for published evidence.
        def handoff(state: Scope) -> refs.Handoff:
            scope = refs.Scope(
                job.tenant, job.repo, topic, state.revision, time() - 60, job.expires_at
            )
            return refs.Handoff(
                scope, {namespace: 1}, assignment={ann: scope, bob: scope}.get, live=None
            )

        runner = handoff(branch)
        assert runner.read(ann) == (original,)
        # Keep the runner's exact window. A CLI handle alone has no end offset.
        (source,) = runner._saved[namespace].references(namespace)
        token = source.location(namespace).encode()
        assert token.startswith("v1.") and refs.Location.decode(token).root == "check"
        windows = {token: source.document()}

        def replay(status: str) -> None:
            assert runner.read(ann, evidence_ref=token) == ((original,) if status == "ok" else ())
            assert runner.read(bob, evidence_ref=token) == ()
            for binary in BINARIES:
                for key, expected in (
                    (deployment.read_key, status),
                    (deployment.bob_key, "unavailable"),
                ):
                    items = context(
                        binary, deployment.reader_url, namespace, key, evidence_ref=token
                    )
                    if expected == "ok":
                        assert len(items) == 1 and items[0]["status"] == "ok"
                        assert items[0]["text"] == original
                    else:
                        assert items == [{"status": expected}]

        def can_read(current: Job, actor: str, ref: str) -> bool:
            client = {"owner": owner, "ann": ann, "bob": bob}[actor]
            return ref == current.repo or visible(client, windows[ref])

        memory = TaskMemory(
            owner,
            "task-memory-" + namespace,
            "usr:admin",
            tmp_path / "úkol.sqlite",
            lambda current: current == job and checkout() == branch,
            can_read,
        )
        memory.setup()
        private = "Soukromý pokus"
        saved = memory.run(
            job,
            job.author,
            {
                "op": "remember",
                "id": "f1",
                "text": private,
                "reason": "Investigate duplicate sends",
                "evidence_refs": [token],
            },
        )
        assert saved["kind"] == "task_finding"
        task = cite("f1", private, memory.namespace)
        recall = {"op": "recall", "id": "f1"}
        denied = {"error": "withheld"}
        assert not visible(ann, task, memory.namespace)
        assert not visible(bob, task, memory.namespace)
        assert memory.run(replace(job, readers=()), "ann", recall) == denied
        assert memory.run(job, "bob", recall) == denied
        for _ in range(3):
            finding = memory.run(job, "ann", recall)
            assert finding == saved
            assert book.lookup(topic, "ann", branch) is None
        replay("ok")
        guide = cite("guide", lesson)
        (handle,) = finding["evidence_refs"]
        check = windows[handle]
        proposal = Review(
            branch,
            "constraint",
            "proposal",
            "2026-12-24",
            [guide, check],
            "A retry can write twice.",
            "The writer deduplicates requests.",
        )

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
            runner = handoff(state)
            replay("ok")
            assert book.lookup(topic, "ann", state) is None
            with pytest.raises(ValueError, match="default branch"):
                book.promote(topic, proposal, state, audience=["ann"], approved=True)

        reviewed = replace(proposal, scope=merged, claim="confirmed_outcome")
        with pytest.raises(ValueError, match="default branch"):
            book.promote(topic, reviewed, merged, audience=["ann"], approved=False)
        with pytest.raises(ValueError, match="Cite"):
            replace(reviewed, evidence_refs=[])
        with pytest.raises(ValueError, match="Shorten"):
            publish(replace(reviewed, reason="📦" * 4100))
        # Reject task notes and check-only proposals before looking up any document.
        before = len(operations)
        for unsupported in ([task], [guide, task], [check], [check, guide]):
            with pytest.raises(ValueError, match="original sources"):
                publish(replace(reviewed, evidence_refs=unsupported))
            assert operations[before:] == []
        with pytest.raises(ValueError, match="Narrow the audience"):
            publish(reviewed, both=True)
        assert book.lookup(topic, "ann", merged) is None
        publish(reviewed)
        assert memory.run(
            job, job.author, {"op": "withdraw", "id": "f1", "version": saved["version"]}
        ) == {"status": "withdrawn", "id": "f1"}
        assert memory.run(job, "ann", recall) == denied
        assert not visible(owner, {"source_id": "_api", "root_id": "f1"}, memory.namespace)
        replay("ok")
        assert not visible(ann, {"source_id": "_api", "root_id": "review/" + topic})
        assert book.lookup(topic, "bob", merged) is None
        before = len(operations)
        result = book.lookup(topic, "ann", merged)
        assert result and result.review == reviewed
        assert result.passages == [lesson, original]
        assert operations[before:] == ["fetch", "fetch"]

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
        runner = handoff(reverted)
        replacement = "No duplicate with the same key"
        owner.write(namespace, {"upserts": [{**row, "text": replacement}]})
        replay("changed")
        assert runner.read(ann) == (replacement,)
        assert book.lookup(topic, "ann", merged) is None
        check = cite("check", replacement)
        reviewed = replace(reviewed, scope=reverted, evidence_refs=[guide, check])
        # A conflicting observation leaves both citations visible. A new review resolves it.
        update = {"id": "follow-up", "text": "Retry is safe", "readers": team}
        owner.write(namespace, {"upserts": [update]})
        follow_up = cite("follow-up", "Retry is safe")
        conflict = replace(
            reviewed,
            claim="inference",
            relation="conflict",
            evidence_refs=[guide, check, follow_up],
            reason="The guide and the new check disagree.",
        )
        publish(conflict)
        result = book.lookup(topic, "ann", reverted)
        assert result and result.review == conflict and result.passages[-1] == "Retry is safe"
        replay("changed")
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
        assert result.passages == ["Retry is safe", replacement]
        replay("changed")
        owner.write(namespace, {"patches": [{"id": "check", "readers": team[:1]}]})
        assert visible(ann, follow_up) and not visible(ann, check)
        assert book.lookup(topic, "ann", reverted) is None
        assert runner.read(ann) == ()
        replay("unavailable")
        owner.write(namespace, {"deletes": ["check"]})
        assert not visible(owner, {"source_id": "_api", "root_id": "check"})
        assert book.lookup(topic, "ann", reverted) is None
        replay("unavailable")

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
        book.withdraw(topic)
        assert book.lookup(topic, "ann", reverted) is None
        publish(revised)
        owner.write(namespace, {"deletes": ["follow-up"]})
        assert book.lookup(topic, "ann", reverted) is None
