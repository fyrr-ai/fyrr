"""In-memory replay for a trusted runner with one reader per authorized scope."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import StrEnum

from fyrr_client import Client

FIXED = "fixed-v1"
FEEDBACK = "feedback-v1"


class Kind(StrEnum):
    OFFERED = "offered"
    OPENED = "opened"
    CITED = "cited"
    HELPFUL = "helpful"
    DISMISSED = "dismissed"
    CORRECTED = "corrected"
    CONFIRMED = "independently_confirmed"
    CONTRADICTED = "contradicted"


@dataclass(frozen=True)
class Scope:
    tenant: str
    project: str
    grants: frozenset[str]


@dataclass(frozen=True)
class Context:
    scope: Scope
    task: str
    symbol: str
    revision: str
    observed_error: str
    exception: str


AdviceKey = tuple[Context, tuple[str, str]]


@dataclass(frozen=True)
class Advice:
    context: Context
    evidence: tuple[tuple[str, str], ...]  # Reviewed (root ID, exact text), advice first.
    source_authority: int
    created_at: int
    reviewed: bool = False

    @property
    def identity(self) -> AdviceKey:
        return self.context, self.evidence[0]

    @property
    def evidence_ids(self) -> tuple[str, ...]:
        return tuple(key for key, _ in self.evidence)


@dataclass(frozen=True)
class Signal:
    advice: Advice
    task_id: str
    retry_key: str
    kind: Kind


@dataclass(frozen=True)
class Decision:
    evidence_ids: tuple[str, ...]
    matches: tuple[str, ...]
    authority: int
    age: int
    tasks: dict[Kind, int]
    reason: str


@dataclass(frozen=True)
class Ranking:
    ranking_version: str
    suggestions: tuple[Decision, ...] = ()
    withheld: tuple[Decision, ...] = ()


@dataclass(frozen=True)
class Replay:
    scope: Scope
    reader: Client
    namespace: str
    _events: dict[str, Signal] = field(default_factory=dict, init=False, repr=False)
    _blocked: dict[str, str] = field(default_factory=dict, init=False, repr=False)

    def suppress(self, evidence_id: str) -> None:
        """Drop all derived state for this evidence, retaining a scoped veto."""
        self._blocked.setdefault(evidence_id, "suppressed")
        for key, event in list(self._events.items()):
            if evidence_id in event.advice.evidence_ids:
                del self._events[key]

    def remove(self, evidence_id: str) -> None:
        self.suppress(evidence_id)
        self._blocked[evidence_id] = "retired"

    def _current(self, candidates: Iterable[Advice]) -> set[Advice]:
        approved = [
            a
            for a in candidates
            if a.context.scope == self.scope
            and self.scope.grants
            and a.reviewed is True
            and a.evidence
            and all(key and text for key, text in a.evidence)
        ]
        ids = sorted({key for a in approved for key in a.evidence_ids})
        rows = {}
        publication = None
        for offset in range(0, len(ids), 5):
            page = self.reader.fetch(
                self.namespace,
                {
                    "documents": [
                        {"source_id": "_api", "root_id": key} for key in ids[offset : offset + 5]
                    ],
                    "consistency": "strong",
                },
            )
            version = page["metadata"]["publication_id"]
            if page["next_cursor"] or page["document_changed"] or page["metadata"]["stale_version"]:
                raise RuntimeError("incomplete fetch")
            if publication is not None and publication != version:
                raise RuntimeError("publication changed")
            publication = version
            for doc in page["documents"]:
                if len(doc["records"]) == 1:
                    rows[doc["root_id"]] = doc["records"][0]["text"]
        return {a for a in approved if all(rows.get(key) == text for key, text in a.evidence)}

    def record(self, signals: Iterable[Signal], *, enabled: bool = False) -> None:
        if enabled is not True:
            return
        batch = list(signals)
        current = self._current({s.advice for s in batch})
        for s in batch:
            if (
                s.advice in current
                and self._blocked.keys().isdisjoint(s.advice.evidence_ids)
                and s.task_id
                and s.retry_key
                and isinstance(s.kind, Kind)
            ):
                if s.kind in (Kind.CONFIRMED, Kind.CONTRADICTED):
                    root = s.advice.evidence_ids[0]
                    verdict = f"{s.task_id} {s.kind} {root}"
                    if not any(
                        key != root and text == verdict for key, text in s.advice.evidence[1:]
                    ):
                        continue
                self._events.setdefault(s.retry_key, s)

    def rank(
        self,
        query: Context,
        candidates: Iterable[Advice],
        task_id: str,
        now: int,
        *,
        enabled: bool = False,
        ranking_version: str = FEEDBACK,
    ) -> Ranking:
        if ranking_version not in (FIXED, FEEDBACK):
            raise ValueError("Unknown ranking version")
        version = ranking_version if enabled is True else FIXED
        if query.scope != self.scope or not query.revision:
            return Ranking(version)
        choices = dict.fromkeys(a for a in candidates if a.evidence)
        events: dict[AdviceKey, list[Signal]] = {a.identity: [] for a in choices}
        evidence = set(choices)
        if version == FEEDBACK:
            for event in self._events.values():
                if event.advice.identity in events:
                    events[event.advice.identity].append(event)
                    evidence.add(event.advice)

        # Validate candidates and later verdicts together at one publication.
        current = self._current(evidence)
        ranked = []
        withheld = []
        for a in choices:
            if a not in current or query.revision != a.context.revision or now < a.created_at:
                continue
            matches = tuple(
                name
                for name in ("task", "symbol", "observed_error", "exception")
                if getattr(query, name) and getattr(query, name) == getattr(a.context, name)
            )
            ids = a.evidence_ids
            blocked = {self._blocked[key] for key in ids if key in self._blocked}
            if "retired" in blocked:
                continue
            history = [s for s in events[a.identity] if s.advice in current and not blocked]
            ids += tuple(sorted({key for s in history for key in s.advice.evidence_ids} - set(ids)))
            counts = Counter(kind for kind, _ in {(s.kind, s.task_id) for s in history})
            offers = sum(s.kind == Kind.OFFERED and s.task_id == task_id for s in history)
            age = now - a.created_at
            reason = ""
            if blocked:
                reason = "suppressed"
            elif counts[Kind.CONTRADICTED] or counts[Kind.CORRECTED]:
                reason = "review conflict" if counts[Kind.CONFIRMED] else "counterevidence"
            elif offers >= 2:
                reason = "repeat limit"
            elif len(matches) < 2:
                reason = "weak match"
            decision = Decision(
                ids, matches, a.source_authority, age, dict(sorted(counts.items())), reason
            )
            if reason:
                withheld.append(decision)
                continue
            votes = counts[Kind.HELPFUL] - counts[Kind.DISMISSED]
            order = (
                -len(matches),
                -bool(counts[Kind.CONFIRMED]),
                -a.source_authority,
                age,
                -max(-2, min(votes, 2)),
                ids,
            )
            ranked.append((order, decision))
        ranked.sort(key=lambda pair: pair[0])
        withheld.sort(key=lambda d: d.evidence_ids)
        return Ranking(version, tuple(d for _, d in ranked), tuple(withheld))
