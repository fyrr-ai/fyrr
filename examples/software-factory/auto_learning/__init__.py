"""Private batch lessons for a trusted runner. Workers never open the journal."""

import hashlib
import json
import os
import re
import sqlite3
import time
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path

from code_memory import Memory
from decisions.reviewed import Scope
from learning.lessons import Evidence, Lesson, _read
from memory_review import Journal
from recovery.check_event import validate_event
from task_memory import Job

from fyrr_client import Client, FyrrError

# Closed vocabulary. Never forward a substring of a message or tool response.
FIELDS = {
    "visible_message": "Retry at MAX_BATCH.",
    "tool_result.batch": "MAX_BATCH",
    "accepted_review": "Use the declared limit.",
    "ci.outcome": "passed",
}


@dataclass(frozen=True)
class Export:
    job: Job
    agent: str
    event_ref: str
    source_ref: str
    version: int
    flaky: bool
    fields: dict[str, object] = field(default_factory=dict, repr=False)
    approved: bool = False


@dataclass(frozen=True)
class Candidate:
    failed_approach: Lesson
    pattern: str
    decision: str
    verified_fix: str
    retry_ref: str
    inputs: tuple[str, ...]
    fingerprint: str
    uncertainty: str = "One retry. No inference about cause or other batch sizes."
    extractor_version: str = "batch-1"


def _digest(*values: object) -> str:
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


@dataclass
class Runner:
    database: Path
    namespace: str
    readers: dict[str, Client]
    job: Job
    agent: str
    current: Callable[[str], Export]
    enabled: bool = False
    allow: tuple[str, ...] = ()
    destination: str = "local"
    cap: int = 0
    clock: Callable[[], float] = time.time
    audit: Counter[str] = field(default_factory=Counter, init=False)

    def __post_init__(self) -> None:
        info = self.database.parent.stat()
        if info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise PermissionError("Runner needs a private directory")
        j = self.job
        self._key = _digest(self.namespace, j.tenant, j.repo, j.author, j.task)
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("CREATE TABLE IF NOT EXISTS work (id PRIMARY KEY, digest, cost, state)")
            db.execute(
                "CREATE TABLE IF NOT EXISTS grants (id, recipient, PRIMARY KEY(id,recipient))"
            )

    def _approved(self, actor: str) -> Export | None:
        j = self.job
        export = self.current(actor)
        if (
            export.approved is not True
            or export.flaky is not False
            or export.job != j
            or export.agent != self.agent
            or export.event_ref != j.task
            or type(export.version) is not int
            or export.version < 1
            or type(export.fields) is not dict
            or len(export.fields) > 16
        ):
            return None
        for key in self.allow:
            value = export.fields.get(key)
            if type(value) is not str or len(value) > 64 or value != FIELDS[key]:
                return None
        return export

    def _derive(self, actor: str) -> Candidate | None:
        j = self.job
        if (
            self.enabled is not True
            or self.destination != "local"
            or self.agent not in ("Claude Code", "Codex", "Gemini CLI")
            or actor not in self.readers
            or not j.author.strip()
            or type(j.expires_at) is not int
            or len(self.allow) > len(FIELDS)
            or len(set(self.allow)) != len(self.allow)
        ):
            return None
        export = self._approved(actor)
        if not export:
            return None
        ref, retry = export.source_ref, j.task + "/retry"
        if not re.fullmatch("[0-9a-f]{32}", ref):
            return None
        version, rows = _read(self.readers[actor], self.namespace, j.task, retry, ref)
        if actor != j.author:
            owner = self._approved(j.author)
            if not owner or (owner.source_ref, owner.version) != (ref, export.version):
                return None
            if _read(self.readers[j.author], self.namespace, j.task, retry, ref) != (version, rows):
                return None
        raw, result, source = rows[j.task], rows[retry], rows[ref]
        if not version or max(len(raw), len(result)) > 4096 or len(source) > 256:
            return None
        failure = validate_event(json.loads(raw))
        success = validate_event(json.loads(result))
        match = re.fullmatch(
            re.escape(j.revision) + r" src/košík\.py MAX_BATCH = ([1-9][0-9]{0,5})", source
        )
        if not match or not re.fullmatch(r"batch/[1-9][0-9]{0,5}", failure["check_id"]):
            return None
        limit = match[1]
        now = self.clock()
        deadline = min(j.expires_at, failure["expires_at"], success["expires_at"])
        if (
            not failure["recorded_at"] <= success["recorded_at"] <= now < deadline
            or failure["evidence_refs"] != [ref]
            or failure["tenant"] != j.tenant
            or failure["run"] != j.assignment
            or failure["repo"] != j.repo
            or failure["branch"] != j.branch
            or failure["revision"] != j.revision
            or failure["task"] != j.task
            or failure["attempt"] != 1
            or failure["event_seq"] != 2
            or "patch_id" in failure
            or success
            != dict(
                failure,
                attempt=2,
                status="finished",
                check_id=f"batch/{limit}",
                recorded_at=success["recorded_at"],
                expires_at=success["expires_at"],
            )
        ):
            return None
        lesson = Evidence(source, raw).derive("rule")
        scope = (self.namespace, asdict(j), self.agent, export.version)
        return Candidate(
            replace(lesson, owner=j.author, expires_at=deadline),
            f"Batch sizes above {limit} exceed MAX_BATCH.",
            f"Retry at the declared limit of {limit}.",
            f"Batch {limit} passed on attempt 2.",
            retry,
            self.allow,
            _digest(scope, rows, self.allow, Candidate.extractor_version),
        )

    def _unavailable(self, exc: Exception) -> None:
        # A callback can put private text in a custom exception's name or message.
        kind = type(exc)
        name = (
            kind.__name__
            if kind in (FyrrError, TimeoutError, ValueError, KeyError)
            else "Exception"
        )
        self.audit["unavailable"] += 1
        self.audit[f"error:{name}"] += 1

    def _live(self, actor: str) -> Candidate | None:
        try:
            return self._derive(actor)
        except Exception as exc:
            self._unavailable(exc)
            return None

    def capture(self, propose: Callable[[str], str] | None = None, *, price: int = 0) -> bool:
        candidate = self._live(self.job.author)
        if (
            not candidate
            or type(price) is not int
            or type(self.cap) is not int
            or not 0 <= self.cap < 2**63
        ):
            return False
        key = self._key
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT digest,state FROM work WHERE id=?", (key,)).fetchone()
            if row:
                if row[0] != candidate.fingerprint or row[1] not in ("pending", "ready"):
                    return False
                # A crash can lose a paid answer. Recover by the verified rule alone.
                propose = None
                self.audit["replays"] += 1
            else:
                spent = db.execute("SELECT coalesce(sum(cost),0) FROM work").fetchone()[0]
                if not 0 <= price <= self.cap - spent or (price and propose is None):
                    return False
                db.execute(
                    "INSERT INTO work VALUES (?,?,?,'pending')", (key, candidate.fingerprint, price)
                )
                db.commit()
                self.audit["reserved"] += price
            if propose is not None:
                selected = {k: FIELDS[k] for k in candidate.inputs}
                data = json.dumps(
                    [candidate.failed_approach.check_id, selected, candidate.verified_fix]
                )
                try:
                    answer = propose(data)
                except Exception as exc:
                    self._unavailable(exc)
                    return False
                if type(answer) is not str or answer != candidate.decision:
                    db.execute(
                        "UPDATE work SET state='rejected' WHERE id=? AND state='pending'", (key,)
                    )
                    self.audit["unsupported"] += 1
                    return False
            return bool(
                db.execute(
                    "UPDATE work SET state='ready' WHERE id=? AND state!='withdrawn'", (key,)
                ).rowcount
            )

    def withdraw(self) -> None:
        """Owner action, independent of source availability. Keep the reservation."""
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute(
                "INSERT INTO work VALUES (?,NULL,0,'withdrawn') ON CONFLICT(id) "
                "DO UPDATE SET state='withdrawn', digest=NULL",
                (self._key,),
            )
            db.execute("DELETE FROM grants WHERE id=?", (self._key,))

    def share(
        self, reader: str, candidate: Candidate, policy: str, *, approved: bool = False
    ) -> bool:
        if policy == "shared_task_finding":
            if reader not in self.job.readers:
                return False
        elif policy != "reviewed_durable_lesson" or approved is not True:
            return False
        if (
            not candidate
            or self.recall(self.job.author, "startup") != candidate
            or self._live(reader) != candidate
        ):
            return False
        with closing(sqlite3.connect(self.database)) as db, db:
            return bool(
                db.execute(
                    "INSERT OR REPLACE INTO grants SELECT id,? FROM work "
                    "WHERE id=? AND state='ready'",
                    (_digest(reader, policy), self._key),
                ).rowcount
            )

    def recall(self, actor: str, trigger: str, policy: str = "local_candidate") -> Candidate | None:
        with closing(sqlite3.connect(self.database)) as db, db:
            if policy == "local_candidate":
                if actor != self.job.author:
                    return None
            elif not db.execute(
                "SELECT 1 FROM grants WHERE id=? AND recipient=?",
                (self._key, _digest(actor, policy)),
            ).fetchone():
                return None
            candidate = self._live(actor)
            if not candidate:
                return None
            if not db.execute(
                "SELECT 1 FROM work WHERE id=? AND state='ready' AND digest=?",
                (self._key, candidate.fingerprint),
            ).fetchone():
                return None
            if trigger in (
                "startup",
                "symbol:MAX_BATCH",
                "error:" + candidate.failed_approach.check_id,
            ):
                return candidate
            return None

    def reviewed(self, actor: str, journal: Journal, memory: Memory) -> str | None:
        """Resolve advice alongside a live brief. Never put it in a checkpoint."""
        try:
            candidate = self.recall(actor, "startup", "reviewed_durable_lesson")
            if (
                not candidate
                or journal.book is not memory.book
                or journal.book.namespace != self.namespace
            ):
                return None
            lesson = candidate.failed_approach
            scope = Scope(self.job.branch, lesson.revision, [lesson.path], ["MAX_BATCH"], [])
            active = journal.view(candidate.fingerprint, actor, current=scope)
            # Withhold both versions while a confirmed replacement awaits supersession.
            if len(active) != 1:
                return None
            (finding,) = active.values()
            for hint in memory.recall(actor):
                if not hint.actionable or not hint.advice:
                    continue
                citation = hint.advice.review.evidence_refs[0]
                if (citation["source_id"], citation["root_id"]) != ("_api", lesson.source_ref):
                    continue
                if (
                    any(
                        support.author == lesson.owner and support.evidence == hint.advice
                        for support in finding.supports
                    )
                    and self.clock() < lesson.expires_at
                ):
                    return hint.advice.review.reason
        except Exception as exc:
            self._unavailable(exc)
        return None
