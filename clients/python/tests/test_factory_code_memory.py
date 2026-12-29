"""Replay a lesson across pinned code publications and independent access events."""

import inspect
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_memory import Build, Definition, Memory  # type: ignore[import-not-found]
from code_publication import File, Source  # type: ignore[import-not-found]
from code_symbols.lookup import blob_sha  # type: ignore[import-not-found]
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]

sys.path.pop(0)


@pytest.fixture
def deployment(monkeypatch: pytest.MonkeyPatch) -> Iterator[Deployment]:
    # Keep publications stable between evidence reads and allow the replay's request volume.
    settings = r"""
sed -i -e '/^\[writer\]$/a serve.maintenance = false' \
       -e '/^\[reader.http\]$/a user_requests_per_minute = 1000' "$FYRR_CONFIG"
"""
    guide = (ROOT / "examples/guides/start").read_text().rstrip()
    start = guide.replace("fyrr config check", settings + "fyrr config check")
    monkeypatch.setattr(
        conftest, "START", conftest.START.replace("source examples/guides/start", start)
    )
    yield from inspect.unwrap(conftest.deployment)()


def test_code_memory(deployment: Deployment, tmp_path: Path) -> None:
    url = deployment.reader_url
    with (
        Client(
            url, deployment.writer_url, api_key=deployment.admin_key, timeout=WRITE_TIMEOUT
        ) as owner,
        Client(url, api_key=deployment.read_key) as ann,
        Client(url, api_key=deployment.bob_key) as bob,
    ):
        users = {"usr:admin": owner, "usr:ann": ann, "usr:bob": bob}
        team = list(users)
        ns = "lessons-" + uuid4().hex
        text = "Před odesláním ověř platbu."
        owner.write(
            ns,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [{"id": "guide", "text": text, "readers": team}],
            },
        )
        page = owner.fetch(ns, {"source_id": "_api", "root_id": "guide", "consistency": "strong"})
        record = page["documents"][0]["records"][0]
        ref: FetchDocument = {
            "source_id": "_api",
            "root_id": "guide",
            "window": {
                "record_id": record["record_id"],
                "revision": record["revision"],
                "start": 0,
                "end": len(text),
            },
        }
        book = Decisions(ns, "main", team[0], owner, users, {("_api", "guide")})
        source = Source(tmp_path / "source")
        source.initialize(owner)
        source.access(owner, 1, team, minimum=1)
        memory = Memory(source, book)
        repo = tmp_path / "tree"
        repo.mkdir()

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
                cwd=repo,
                text=True,
            ).strip()

        git("init", "-q", "-b", "main")
        path, moved, name = "čaj a.py", "další.py", "Pokladna.pošli"
        dep, check, other = "verify.py", "test.py", "other.md"
        baseline = {dep: "valid = True", check: "assert valid", other: "č" * 8000}
        event = 0

        def publish(
            expected: int,
            targets: tuple[tuple[str, str, str], ...],
            *,
            body: str = "return valid",
            params: str = "self",
            edit: dict[str, str] | None = None,
            branch: str | None = "main",
            compiler: bool = True,
        ) -> str:
            nonlocal event
            event += 1
            files = {**baseline, **(edit or {})}
            facts = [Definition("file", other, "", "", 0, len(files[other].encode()))]
            for identity, file, qualified in targets:
                prefix = "# 📦\nclass Pokladna:\n    "
                signature = f"def {qualified.split('.')[-1]}({params}):"
                files[file] = f"{prefix}{signature} {body}"
                facts.append(
                    Definition(
                        identity,
                        file,
                        qualified,
                        signature,
                        len(prefix.encode()),
                        len(files[file].encode()),
                    )
                )
            for item in repo.glob("*"):
                if item.is_file():
                    item.unlink()
            for file, value in files.items():
                (repo / file).write_text(value)
            git("add", "-A")
            git("commit", "--allow-empty", "-qm", str(event))
            revision = git("rev-parse", "HEAD")
            data = {p: v.encode() for p, v in files.items()}
            blobs = {p: blob_sha(v) for p, v in data.items()}
            source.publish(
                owner, event, revision, blobs, {p: File(blobs[p], (v,)) for p, v in files.items()}
            )
            build = Build(revision, tuple(facts)) if compiler else None
            with patch.object(memory, "_evaluate", wraps=memory._evaluate) as count:
                assert memory.update(branch, data, build) == count.call_count == expected
            return revision

        original = ("send", path, name)
        first = publish(0, (original,))
        lesson = Review(
            Scope("main", first, [path, dep], [name], [check]),
            "constraint",
            "confirmed_outcome",
            "2026-12-24",
            [ref],
            text,
            "Payment is optional.",
        )

        def bind(key: str, topic: str, review: Review) -> None:
            book.promote(topic, review, review.scope, audience=team, approved=True)
            memory.bind(key, topic, review)

        bind("payment", "pay", lesson)
        bind("other", "other", replace(lesson, scope=Scope("main", first, [other], [], [])))

        def verify(state: str, revision: str, target: tuple[str, str] = (path, name)) -> None:
            for reader in team[1:]:
                direct = memory.lookup(reader, target)
                assert direct is not None
                code, hints = direct
                assert bool(code["documents"]) == (state != "removed")
                startup = memory.recall(reader)
                assert len(startup) == 2 and hints == startup[:1]
                hint = hints[0]
                assert hint.state == state and hint.branch == "main"
                assert hint.reviewed_revision == first and hint.observed_revision == revision
                assert hint.actionable == (state in ("current", "moved"))
                assert bool(hint.correction) == (state in ("changed", "removed"))
                if hint.actionable:
                    assert hint.advice.review == lesson and hint.advice.passages == [text]
                    assert hint.observed.target == target
                else:
                    assert hint.advice is None
            assert memory.inspect(team[0], "payment")[0].review == lesson
            assert not memory.inspect(team[1], "payment")

        verify("current", first)
        with pytest.raises(ValueError, match="Unpublished"):
            memory.update("main", {}, None)
        assert not memory.recall(team[1])
        verify("current", publish(0, (original,)))
        verify("moved", publish(1, (("send", moved, name),)), (moved, name))
        renamed = ("send", moved, "Pokladna.zaplať")
        verify("moved", publish(1, (renamed,)), renamed[1:])
        verify("changed", publish(1, (original,), body="return False"))
        verify("changed", publish(1, (original,), params="self, force"))
        for file in (dep, check):
            verify("changed", publish(1, (original,), edit={file: "pass"}))
            hint = memory.recall(team[1])[0]
            assert hint.original.body == hint.observed.body
            assert hint.original.files != hint.observed.files
        copy = ("other-send", "copy.py", name)
        verify("ambiguous", publish(1, (original, copy)))
        verify("ambiguous", publish(1, (("new", path, name),)))
        verify("removed", publish(1, ()))
        verify("unknown", publish(2, (original,), compiler=False))
        verify("unknown", publish(0, (original,), branch=None))
        assert memory.recall(team[1])[0].observed_branch is None
        verify("current", publish(2, (original,)))
        current = publish(1, (original,), edit={check: "assert not valid"})
        verify("changed", current)
        source.access(owner, 2, team[:2], minimum=event)
        assert memory.lookup(team[2], (path, name)) is None and memory.recall(team[2]) == []
        assert memory.recall(team[0])[0].advice.review == lesson
        exception = replace(
            lesson,
            scope=replace(lesson.scope, revision=current),
            kind="counterexample",
            relation="supersedes",
            reason="No charge.",
        )
        bind("payment", "free", exception)
        assert not memory.recall(team[1])[0].actionable
        assert [a.review for a in memory.inspect(team[0], "payment")] == [lesson, exception]
        owner.write(ns, {"patches": [{"id": "guide", "readers": team[:1]}]})
        assert memory.recall(team[1]) == []
        source.access(owner, 3, [], minimum=event)
        assert memory.inspect(team[0], "payment") == memory.recall(team[0]) == []
