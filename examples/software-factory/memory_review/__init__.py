"""Private review journal for a single repository and its trusted source owner."""

import hashlib
import json
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Literal, get_args

from decisions.reviewed import Advice, Decisions, Review, Scope

Relation = Literal["contradiction", "refinement", "narrower_scope", "replacement"]
Action = Literal["confirm", "reject", "amend", "supersede", "pin", "unpin", "withdraw"]
CLOSED = ("reject", "supersede", "withdraw")


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@dataclass
class _Submission:
    author: str
    review: Review
    audience: list[str]
    valid_from: int
    valid_until: int
    recorded_at: float
    promotion: str = ""


@dataclass
class _State:
    relation: Relation | None = None
    target: str = ""
    version: int = 0
    action: str = "pending"
    pinned: bool = False
    approved_at: float | None = None
    submissions: dict[str, _Submission] = field(default_factory=dict)

    def replay(self, action: str, data: str, at: float) -> None:
        self.version += 1
        if action == "submit":
            digest, self.relation, self.target, item = json.loads(data)
            review = item.pop("review")
            item["review"] = Review(scope=Scope(**review.pop("scope")), **review)
            self.submissions[digest] = _Submission(**item)
            return
        self.action = action
        if action in ("confirm", "amend"):
            self.approved_at = at
            reason, promotions = json.loads(data)
            for digest, item in self.submissions.items():
                item.review = replace(item.review, reason=reason)
                item.promotion = promotions.get(digest, "")
        if action in ("pin", "unpin"):
            self.pinned = action == "pin"


@dataclass(frozen=True)
class Support:
    author: str
    recorded_at: float
    valid_from: int
    valid_until: int
    evidence: Advice


@dataclass
class Finding:
    summary: str
    supports: list[Support]
    approved_at: float | None
    pinned: bool
    related: dict[str, Relation] = field(default_factory=dict)
    uncertain: bool = False


@dataclass
class Journal:
    book: Decisions
    database: Path
    clock: Callable[[], float] = time.time

    def __post_init__(self) -> None:
        with closing(sqlite3.connect(self.database)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS history (
                    topic TEXT, id TEXT, recorded_at REAL, action TEXT, data TEXT
                );
                CREATE TABLE IF NOT EXISTS retries (key TEXT PRIMARY KEY, digest TEXT);
            """)

    @contextmanager
    def _transaction(
        self, topic: str, as_of: float | None = None
    ) -> Iterator[tuple[float, dict[str, _State], sqlite3.Connection]]:
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            at = now if as_of is None else min(now, as_of)
            states: dict[str, _State] = {}
            rows = db.execute(
                "SELECT id, action, data, recorded_at FROM history WHERE topic=? ORDER BY rowid",
                (topic,),
            )
            for key, action, data, recorded in rows:
                if recorded > now:
                    raise ValueError("Clock moved backwards")
                if recorded <= at:
                    states.setdefault(key, _State()).replay(action, data, recorded)
            yield at, states, db

    def submit(
        self,
        topic: str,
        author: str,
        retry: str,
        review: Review,
        audience: list[str],
        valid_from: int,
        valid_until: int,
        *,
        relation: Relation | None = None,
        target: str = "",
    ) -> tuple[str, int]:
        """Runner-only receipt. A contribution can never edit a promotion."""
        if (
            not all(s.strip() for s in (topic, author, retry))
            or valid_from >= valid_until
            or not audience
            or not set(audience) <= self.book.readers.keys()
            or review.relation != "current"
            or (relation is not None and relation not in get_args(Relation))
        ):
            raise ValueError("invalid_request")
        # Review dates and citation windows distinguish contributions to the same rule.
        claim = asdict(review)
        del claim["reviewed_on"], claim["evidence_refs"]
        key = _digest([topic, claim])
        with self._transaction(topic) as (now, states, db):
            state = states.get(key, _State(relation, target))
            if (
                state.action in CLOSED
                or (state.relation, state.target) != (relation, target)
                or bool(relation) != bool(target)
                or (target and target not in states)
            ):
                raise ValueError("stale_edit")
            item = _Submission(author, review, sorted(set(audience)), valid_from, valid_until, now)
            digest = _digest([key, asdict(replace(item, recorded_at=0))])
            token = _digest([author, retry])
            db.execute("INSERT OR IGNORE INTO retries VALUES (?,?)", (token, digest))
            saved = db.execute("SELECT digest FROM retries WHERE key=?", (token,)).fetchone()
            if saved != (digest,):
                raise ValueError("stale_edit")
            if digest not in state.submissions:
                data = json.dumps([digest, relation, target, asdict(item)])
                db.execute("INSERT INTO history VALUES (?,?,?,'submit',?)", (topic, key, now, data))
                state.version += 1
            return key, state.version

    def review(
        self,
        topic: str,
        key: str,
        version: int,
        action: Action,
        *,
        current: Scope | None = None,
        amendment: str = "",
    ) -> int:
        """Only the human owner can approve, correct or retire a finding."""
        with self._transaction(topic) as (_, states, db):
            state = states.get(key)
            if (
                not state
                or type(version) is not int
                or version != state.version
                or state.action in CLOSED
            ):
                raise ValueError("stale_edit")
            if action not in get_args(Action) or (action == "amend") != bool(amendment):
                raise ValueError("invalid_request")
            state.version += 1
            data = ""
            if action in ("confirm", "amend"):
                if current is None:
                    raise ValueError("Check the current checkout")
                reason = amendment or next(iter(state.submissions.values())).review.reason
                published: dict[str, bool] = {}
                promotions = {}
                for digest, item in state.submissions.items():
                    review = replace(item.review, reason=reason)
                    name = "memory/" + _digest([key, state.version, asdict(review), item.audience])
                    if name not in published:
                        # Skip a stale bundle as a whole, never remove a required citation.
                        published[name] = bool(self.book._evidence(self.book.owner, review))
                        if published[name]:
                            self.book.promote(
                                name, review, current, audience=item.audience, approved=True
                            )
                    if published[name]:
                        promotions[digest] = name
                if not promotions:
                    raise ValueError("Check the original sources")
                data = json.dumps([reason, promotions])
            elif action in ("pin", "unpin") and state.approved_at is None:
                raise ValueError("Confirm first")
            elif action == "supersede" and not any(
                other.target == key
                and other.relation == "replacement"
                and other.approved_at is not None
                and other.action not in CLOSED
                for other in states.values()
            ):
                raise ValueError("Confirm a replacement first")
            db.execute(
                "INSERT INTO history VALUES (?,?,?,?,?)",
                (topic, key, self.clock(), action, data),
            )
            return state.version

    def _resolve(self, item: _Submission, reader: str) -> Advice | None:
        review = item.review
        if item.promotion:
            return self.book.lookup(item.promotion, reader, review.scope)
        page = self.book._evidence(self.book.readers[reader], review)
        if not page:
            return None
        return Advice(review, [doc["records"][0]["text"] for doc in page["documents"]])

    def view(
        self,
        topic: str,
        reader: str,
        *,
        current: Scope | None = None,
        as_of: float | None = None,
        query: str = "",
    ) -> dict[str, Finding]:
        """Inspect the group, or pass current for scoped recall and search."""
        if reader not in self.book.readers:
            return {}
        with self._transaction(topic, as_of) as (at, states, _):
            visible: dict[str, Finding] = {}
            cache: dict[str, Advice | None] = {}
            for key, state in states.items():
                if state.action in CLOSED:
                    continue
                supports = []
                for item in state.submissions.values():
                    start, end = item.valid_from, item.valid_until
                    if (
                        reader not in item.audience
                        or not start <= at < end
                        or (state.approved_at is not None and not item.promotion)
                    ):
                        continue
                    review = item.review
                    bundle = item.promotion or _digest(asdict(review))
                    if bundle not in cache:
                        cache[bundle] = self._resolve(item, reader)
                    advice = cache[bundle]
                    if advice and advice.review == review:
                        supports.append(Support(item.author, item.recorded_at, start, end, advice))
                if supports:
                    summary = supports[0].evidence.review.reason
                    visible[key] = Finding(summary, supports, state.approved_at, state.pinned)

            # Build edges only inside the authorized graph, before searching either side.
            for key, finding in visible.items():
                state = states[key]
                if state.relation and state.target in visible:
                    finding.related[state.target] = state.relation
                    if state.relation == "contradiction":
                        finding.uncertain = visible[state.target].uncertain = True
            return {
                key: fact
                for key, fact in visible.items()
                if query.casefold() in fact.summary.casefold()
                and (
                    current is None
                    or (
                        fact.approved_at is not None
                        and not fact.uncertain
                        and fact.supports[0].evidence.review.scope == current
                    )
                )
            }
