"""Owner-side code links for one published repository and its private reviews."""

import re
from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from typing import Literal

from code_publication import Source, Unavailable
from code_symbols.lookup import blob_sha
from decisions.reviewed import Advice, Decisions, Review

from fyrr_client.models import FetchOutput

State = Literal["current", "moved", "changed", "removed", "ambiguous", "unknown"]
Target = tuple[str, str]  # path, qualified name (empty for a file)
Fact = tuple[str, Target, str, str]


@dataclass(frozen=True)
class Definition:
    identity: str  # verified continuity across revisions, never inferred from the name
    path: str
    qualified_name: str
    signature: str
    start_byte: int
    end_byte: int

    def fingerprint(self, data: bytes) -> tuple[str, str]:
        if not self.identity or not 0 <= self.start_byte < self.end_byte <= len(data):
            raise ValueError("Invalid definition")
        text = data[self.start_byte : self.end_byte].decode()
        signature = self.signature
        if not self.qualified_name:
            if signature or (self.start_byte, self.end_byte) != (0, len(data)):
                raise ValueError("Expected the whole file")
        elif not signature or not text.startswith(signature):
            raise ValueError("Signature outside definition")
        body = text[len(signature) :]
        name = self.qualified_name.rsplit(".", 1)[-1]
        if (
            name
            and signature.count(name) == 1
            and re.search(rf"(?<!\w){re.escape(name)}(?!\w)", signature)
        ):
            signature = signature.replace(name, "\0")
        return sha256(signature.encode()).hexdigest(), sha256(body.encode()).hexdigest()


@dataclass(frozen=True)
class Build:
    revision: str
    definitions: tuple[Definition, ...]


@dataclass(frozen=True)
class Evidence:
    target: Target
    signature: str
    body: str
    files: tuple[tuple[str, str | None], ...]


@dataclass(frozen=True)
class Hint:
    topic: str
    state: State
    branch: str
    reviewed_revision: str
    observed_branch: str | None
    observed_revision: str
    original: Evidence
    observed: Evidence | None
    actionable: bool
    advice: Advice | None
    correction: str | None


@dataclass
class _Link:
    topic: str
    review: Review
    identity: str
    original: Evidence
    state: State = "current"
    observed: Evidence | None = None

    def watches(self) -> set[str]:
        path, name = self.original.target
        keys = {"id:" + self.identity, "name:" + (name or path)}
        return keys | {"file:" + path for path, _ in self.original.files}


class Memory:
    def __init__(self, source: Source, book: Decisions) -> None:
        self.source, self.book = source, book
        self.namespace = source.status()[0].namespace
        self._history: dict[str, list[_Link]] = defaultdict(list)
        self._facts: dict[str, list[Fact]] = {}
        self._blobs: dict[str, str] = {}
        self._revision = ""
        self._known = False
        self._branch: str | None = None

    def update(self, branch: str | None, files: dict[str, bytes], build: Build | None) -> int:
        """Install the complete, pinned manifest. Return the number of links rechecked."""
        self._revision = ""  # A failed refresh must not serve the last result.
        version, stage = self.source.status()
        revision = version.revision
        if stage or not revision or version.namespace != self.namespace:
            raise Unavailable
        blobs = {"file:" + p: blob_sha(data) for p, data in files.items()}  # type: ignore[no-untyped-call]
        if blobs != self.source._content().blobs:
            raise ValueError("Unpublished tree")
        facts: dict[str, list[Fact]] = defaultdict(list)
        known = (
            branch == self.book.default_branch
            and build is not None
            and build.revision == revision
            and re.fullmatch(r"[a-f0-9]{40}(?:[a-f0-9]{24})?", revision) is not None
        )
        if known and build:
            for d in build.definitions:
                target = d.path, d.qualified_name
                fact = d.identity, target, *d.fingerprint(files[d.path])
                facts["id:" + d.identity].append(fact)
                facts["name:" + (d.qualified_name or d.path)].append(fact)
        changed = {k for k in blobs.keys() | self._blobs if blobs.get(k) != self._blobs.get(k)}
        changed.update(k for k in facts.keys() | self._facts if facts.get(k) != self._facts.get(k))
        # Adding or removing a namesake also affects a previously renamed definition.
        for key in tuple(changed):
            if key.startswith("name:"):
                changed.update("id:" + fact[0] for fact in facts.get(key, []))
        refresh = known != self._known
        self._branch = branch
        self._revision, self._known = revision, known
        self._facts, self._blobs = facts, blobs
        count = 0
        for history in self._history.values():
            link = history[-1]
            if refresh or changed.intersection(link.watches()):
                link.state, link.observed = self._evaluate(link)
                count += 1
        return count

    def _files(self, review: Review) -> tuple[tuple[str, str | None], ...]:
        paths = review.scope.paths[1:] + review.scope.check_ids
        return tuple((p, self._blobs.get("file:" + p)) for p in paths)

    def bind(self, lesson: str, topic: str, review: Review) -> None:
        """Append a separately promoted review. Never replace a reviewed topic."""
        scope = review.scope
        version, stage = self.source.status()
        if (
            stage
            or not self._known
            or version.namespace != self.namespace
            or scope.revision != self._revision
            or version.revision != self._revision
            or not scope.paths
            or len(scope.symbols) > 1
        ):
            raise ValueError("Review the published definition")
        target = scope.paths[0], scope.symbols[0] if scope.symbols else ""
        matches = self._facts.get("name:" + (target[1] or target[0]), [])
        files = self._files(review)
        if len(matches) != 1 or matches[0][1] != target or any(not sha for _, sha in files):
            raise ValueError("Missing or ambiguous review evidence")
        identity, _, signature, body = matches[0]
        if len(self._facts["id:" + identity]) != 1:
            raise ValueError("Ambiguous identity")
        with self.source._guard(self.book.readers[self.book.owner_id], version):
            advice = self.book.lookup(topic, self.book.owner_id, scope)
        if not advice or advice.review != review:
            raise ValueError("Expected an owner's approved review")
        history = self._history[lesson]
        if history and history[-1].topic == topic and history[-1].review == review:
            return
        if any(link.topic == topic for link in history):
            raise ValueError("Use a new topic for a correction")
        proof = Evidence(target, signature, body, files)
        history.append(_Link(topic, deepcopy(review), identity, proof, observed=proof))

    def _evaluate(self, link: _Link) -> tuple[State, Evidence | None]:
        if not self._known:
            return "unknown", None
        original = link.original
        path, name = original.target
        matches = self._facts.get("id:" + link.identity, [])
        namesakes = self._facts.get("name:" + (name or path), [])
        if not matches:
            return ("ambiguous" if namesakes else "removed"), None
        if len(matches) != 1 or any(f != matches[0] for f in namesakes):
            return "ambiguous", None
        _, target, signature, body = matches[0]
        if len(self._facts["name:" + (target[1] or target[0])]) != 1:
            return "ambiguous", None
        observed = Evidence(target, signature, body, self._files(link.review))
        if (signature, body, observed.files) != (original.signature, original.body, original.files):
            return "changed", observed
        return ("current" if target == original.target else "moved"), observed

    def inspect(self, reader: str, lesson: str) -> list[Advice]:
        """Only the currently authorized owner can inspect superseded reviews."""
        version, _ = self.source.status()
        user = self.book.readers.get(reader)
        if not user or reader != self.book.owner_id or version.namespace != self.namespace:
            return []
        try:
            with self.source._guard(user, version):
                return [
                    advice
                    for link in self._history.get(lesson, [])
                    if (advice := self.book.lookup(link.topic, reader, link.review.scope))
                    and advice.review == link.review
                ]
        except Unavailable:
            return []

    def lookup(self, reader: str, target: Target) -> tuple[FetchOutput, list[Hint]] | None:
        user = self.book.readers.get(reader)
        version, _ = self.source.status()
        if not user or version.namespace != self.namespace:
            return None
        try:
            page = self.source.fetch(user, self.book.owner, version, target[0])
        except Unavailable:
            return None
        hints = self.recall(reader, target)
        return (page, hints) if self.source.status() == (version, None) else None

    def recall(self, reader: str, target: Target | None = None) -> list[Hint]:
        """Without a target this is startup recall. A direct lookup uses the same gate."""
        user = self.book.readers.get(reader)
        version, _ = self.source.status()
        if not user or version.namespace != self.namespace or version.revision != self._revision:
            return []
        hints = []
        try:
            with self.source._guard(user, version):
                for history in self._history.values():
                    link = history[-1]
                    if target and target != (link.observed or link.original).target:
                        continue
                    review = link.review
                    advice = self.book.lookup(link.topic, reader, review.scope)
                    if not advice or advice.review != review:
                        continue
                    actionable = (
                        link.state in ("current", "moved")
                        and review.kind != "counterexample"
                        and review.relation != "conflict"
                        and review.claim == "confirmed_outcome"
                    )
                    correction = {
                        "changed": "Recheck the claim against the changed evidence.",
                        "removed": "Retire the claim or cite a replacement.",
                    }.get(link.state)
                    hints.append(
                        Hint(
                            link.topic,
                            link.state,
                            review.scope.branch,
                            review.scope.revision,
                            self._branch,
                            self._revision,
                            link.original,
                            link.observed,
                            actionable,
                            advice if actionable or reader == self.book.owner_id else None,
                            correction,
                        )
                    )
        except Unavailable:
            return []
        return hints
