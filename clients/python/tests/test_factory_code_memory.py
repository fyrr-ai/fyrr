"""Replay a lesson across pinned code publications and independent access events."""

import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument

from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_memory import Build, Definition, Memory, replay  # type: ignore[import-not-found]
from code_publication import File, Source  # type: ignore[import-not-found]
from code_symbols.lookup import blob_sha  # type: ignore[import-not-found]
from decisions.reviewed import Decisions, Review, Scope  # type: ignore[import-not-found]

sys.path.pop(0)


FULL = Path(shutil.which("fyrr") or "fyrr")


@pytest.fixture(params=replay.readers(FULL))
def deployment(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Deployment]:
    with replay.deployment(FULL, request.param, tmp_path) as instance:
        yield instance


class CheckedTransport(httpx.HTTPTransport):
    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = super().handle_request(request)
        assert response.status_code != 429
        return response


def test_code_memory(deployment: Deployment, tmp_path: Path) -> None:
    url = deployment.reader_url
    with (
        Client(
            url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            transport=CheckedTransport(),
        ) as owner,
        Client(url, api_key=deployment.read_key, transport=CheckedTransport()) as ann,
        Client(url, api_key=deployment.bob_key, transport=CheckedTransport()) as bob,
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
        dep, check, other = "verify.py", "test.py", name  # file and symbol share a name
        baseline = {
            dep: "def ok_check(): return True\ndef noop(): return False",
            check: "assert valid()",
            other: "č" * 8000,
        }
        pins: list[tuple[dict[str, bytes], Build]] = []
        event = 0

        def publish_tree(revision: str, data: dict[str, bytes]) -> None:
            nonlocal event
            event += 1
            blobs = {p: blob_sha(v) for p, v in data.items()}
            files = {p: File(blobs[p], (v.decode(),)) for p, v in data.items()}
            source.publish(owner, event, revision, blobs, files)
            assert memory.lookup(team[1], (path, name)) is None

        def publish(
            expected: int,
            targets: tuple[tuple[str, str, str], ...],
            *,
            body: str = "return valid()",
            params: str = "self, pošli_hned",
            imported: str = "ok_check",
            resolved: bool = True,
            edit: dict[str, str] | None = None,
            branch: str | None = "main",
            compiler: bool = True,
        ) -> str:
            files = {**baseline, **(edit or {})}
            facts = [
                Definition(
                    "file", other, "", "", 0, len(files[other].encode()), sha256(b"").hexdigest()
                )
            ]
            references = sha256(f"verify.{imported}".encode()).hexdigest() if resolved else None
            for identity, file, qualified in targets:
                prefix = f"from verify import {imported} as valid\n# 📦\nclass Pokladna:\n    "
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
                        references,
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
            publish_tree(revision, data)
            build = Build(revision, tuple(facts)) if compiler else None
            if build:
                pins.append((data, build))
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
        file_review = replace(lesson, scope=Scope("main", first, [other], [], []))
        bind("other", "other", file_review)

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
                if state in ("unknown", "ambiguous", "removed"):
                    assert hint.observed is None
                if hint.actionable:
                    assert hint.advice.review == lesson and hint.advice.passages == [text]
                    assert hint.observed.target == target
                else:
                    assert hint.advice is None
            assert memory.inspect(team[0], "payment")[0].review == lesson
            assert not memory.inspect(team[1], "payment")

        verify("current", first)
        publish_tree(first, pins[0][0])  # A new event can carry the same revision.
        memory.update("main", *pins[0])
        with pytest.raises(ValueError, match="Unpublished"):
            memory.update("main", {}, None)
        assert not memory.recall(team[1]) and memory.lookup(team[1], (path, name)) is None
        verify("current", publish(0, (original,)))
        verify("changed", publish(1, (original,), imported="noop"))
        swap = memory.recall(team[1])[0]
        assert swap.observed.body == swap.original.body
        assert swap.observed.references_digest != swap.original.references_digest
        verify("current", publish(1, (original,)))
        verify("unknown", publish(1, (original,), resolved=False))
        location = ("send", moved, name)
        second = publish(1, (location,))
        verify("moved", second, location[1:])

        memory = Memory(source, book)
        memory.replay("main", *pins[0])
        memory.bind("payment", "pay", lesson)
        memory.bind("other", "other", file_review)
        assert not memory.recall(team[1]) and not memory.inspect(team[0], "payment")
        assert memory.lookup(team[1], location[1:]) is None
        memory.replay("main", *pins[-1])
        assert not memory.recall(team[1]) and memory.lookup(team[1], location[1:]) is None
        memory.update("main", *pins[-1])
        verify("moved", second, location[1:])
        renamed = ("send", moved, "Pokladna.zaplať")
        verify("moved", publish(1, (renamed,)), renamed[1:])
        verify("moved", publish(1, (location,)), location[1:])
        copy = ("other-send", "copy.py", name)
        verify("unknown", publish(2, (location,), compiler=False), location[1:])
        candidate = ("send", "candidate.py", name)
        ambiguous = publish(2, (candidate, copy))
        verify("ambiguous", ambiguous, candidate[1:])
        assert memory.lookup(team[1], location[1:])[1] == memory.recall(team[1])[:1]
        verify("removed", publish(1, ()), location[1:])
        verify("current", publish(1, (original,)))
        verify("changed", publish(1, (original,), body="return False"))
        verify("current", publish(1, (original,)))  # Revert the behavior change.
        verify("changed", publish(1, (original,), params="self, force"))
        for file in (dep, check):
            verify("changed", publish(1, (original,), edit={file: "pass"}))
            hint = memory.recall(team[1])[0]
            assert hint.original.body == hint.observed.body
            assert hint.original.files != hint.observed.files
        verify("ambiguous", publish(1, (original, copy)))
        verify("ambiguous", publish(1, (("new", path, name),)))
        verify("removed", publish(1, ()))
        verify("unknown", publish(2, (original,), compiler=False))
        verify("unknown", publish(0, (original,), branch=None))
        assert memory.recall(team[1])[0].observed_branch is None
        verify("changed", publish(2, (original,), edit={check: "assert not valid"}))
        current = publish(1, (original,))
        verify("current", current)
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
        direct = memory.lookup(team[1], (path, name))
        assert direct is not None and direct[1] == memory.recall(team[1])[:1]
        (hint,) = direct[1]
        assert hint.topic == "free" and not hint.actionable and hint.advice is None
        assert [a.review for a in memory.inspect(team[0], "payment")] == [lesson, exception]
        owner.write(ns, {"patches": [{"id": "guide", "readers": team[:1]}]})
        direct = memory.lookup(team[1], (path, name))
        assert direct is not None and direct[1] == memory.recall(team[1]) == []
        source.access(owner, 3, [], minimum=event)
        assert memory.inspect(team[0], "payment") == memory.recall(team[0]) == []
