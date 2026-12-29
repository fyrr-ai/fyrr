"""Advisory snapshots for one trusted runner assignment."""

import json
import sqlite3
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from recovery import check_event
from task_memory import Job, TaskMemory, _valid

from fyrr_client import FyrrError

_STATUS_FIELDS = ("role", "paths", "symbol_refs", "blocking_question", "next_known_step")


def _safe(value: str) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 256
        and value.isprintable()
        and bool(value.strip())
        and "fyrr_key_" not in value.lower()
        and not check_event._SECRET.search(value)
    )


@dataclass(frozen=True)
class Activity:
    memory: TaskMemory
    checks: Path
    job: Job
    enabled: bool = False
    attempt: int = 1

    def withdraw(self) -> None:
        """Retire even before first delivery or while the reader is offline."""
        key = self.job.assignment
        with closing(sqlite3.connect(self.memory.database)) as db, db:
            db.execute("INSERT OR IGNORE INTO retired(id) VALUES (?)", (key,))
            db.execute("DELETE FROM pending WHERE id=?", (key,))
        with suppress(FyrrError, httpx.HTTPError, sqlite3.Error):
            self.memory.cleanup(key)

    def _allowed(self, actor: str, refs: list[str]) -> bool:
        try:
            return all(self.memory.can_read(self.job, actor, r) is True for r in refs)
        except Exception:
            return False

    def _read(self, actor: str, db: sqlite3.Connection | None = None) -> dict[str, Any] | None:
        request = {"op": "recall", "id": self.job.assignment}
        if self.enabled is not True or not _valid(request):
            return None
        record = (
            self.memory.run(self.job, actor, request)
            if db is None
            else self.memory._run(db, self.job, actor, request, None)
        )
        if "error" in record:
            return None
        data: dict[str, Any] = json.loads(record["text"])
        refs = data["paths"] + data["symbol_refs"]
        if data.get("answer"):
            refs.append(data["answer"]["source"])
        if not self._allowed(actor, refs):
            return None
        return dict(
            data,
            version=record["version"],
            expires_at=min(self.job.expires_at, record["expires_at"]),
        )

    def _save(
        self,
        actor: str,
        data: dict[str, Any],
        event_seq: int,
        event_ts: int,
        version: int | None = None,
    ) -> bool:
        if not (
            check_event._positive(event_seq)
            and check_event._positive(event_ts)
            and event_ts <= self.memory.clock() < self.job.expires_at
        ):
            return False
        key = self.job.assignment
        try:
            # Compare against the same snapshot used for the write and sequence update.
            with closing(sqlite3.connect(self.memory.database)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute(
                    "CREATE TABLE IF NOT EXISTS activity_seq (id TEXT PRIMARY KEY, seq INTEGER)"
                )
                seen = db.execute("SELECT seq FROM activity_seq WHERE id=?", (key,)).fetchone()
                if seen and event_seq <= seen[0]:
                    return False
                previous = self._read(actor, db)
                if version is not None:
                    if not previous or previous["version"] != version:
                        return False
                    source = data["answer"]["source"]
                    if not (
                        previous["blocking_question"]
                        and self._allowed(actor, [source])
                        and self._allowed(self.job.author, [source])
                    ):
                        return False
                    data.update((k, previous[k]) for k in _STATUS_FIELDS)
                elif previous and previous["blocking_question"] == data["blocking_question"]:
                    data["answer"] = previous.get("answer")

                request: dict[str, Any] = {"id": key, "reason": "activity"}
                if previous:
                    if event_seq <= previous["event_seq"] or event_ts < previous["event_ts"]:
                        return False
                    request.update(op="correct", version=previous["version"])
                else:
                    request.update(op="remember", evidence_refs=[self.job.task])
                duplicate = previous is not None and all(
                    previous.get(k) == v for k, v in data.items()
                )
                if not duplicate:
                    request["text"] = json.dumps(
                        dict(data, event_seq=event_seq, event_ts=event_ts), ensure_ascii=False
                    )
                    if not _valid(request):
                        return False
                    result = self.memory._run(db, self.job, self.job.author, request, None)
                    if "error" in result:
                        return False
                db.execute("INSERT OR REPLACE INTO activity_seq VALUES (?, ?)", (key, event_seq))
                return not duplicate
        except (FyrrError, httpx.HTTPError, sqlite3.Error, ValueError, KeyError, TypeError):
            return False

    def publish(
        self,
        event_seq: int,
        event_ts: int,
        *,
        role: str,
        paths: tuple[str, ...] = (),
        symbol_refs: tuple[str, ...] = (),
        blocking_question: str | None = None,
        next_known_step: str,
    ) -> bool:
        job = self.job
        if not (
            self.enabled is True
            and isinstance(paths, tuple)
            and isinstance(symbol_refs, tuple)
            and 0 < len(paths) + len(symbol_refs) <= 32
            and check_event._positive(job.expires_at)
            and all(map(_safe, (job.author, job.task, job.repo, job.branch, job.revision)))
            and all(map(_safe, (job.tenant, job.assignment, role, next_known_step, *job.readers)))
            and all(map(_safe, (*paths, *symbol_refs)))
            and (blocking_question is None or _safe(blocking_question))
            and self._allowed(job.author, [*paths, *symbol_refs])
        ):
            return False
        data = dict(
            role=role,
            paths=sorted(set(paths)),
            symbol_refs=sorted(set(symbol_refs)),
            blocking_question=blocking_question,
            next_known_step=next_known_step,
        )
        return self._save(job.author, data, event_seq, event_ts)

    def answer(
        self, actor: str, source: str, text: str, *, version: int, event_seq: int, event_ts: int
    ) -> bool:
        """Bind an authenticated human reply or correction to the exact snapshot seen."""
        if (
            self.enabled is not True
            or type(version) is not int
            or not _safe(text)
            or not _safe(source)
        ):
            return False
        data = {"answer": dict(author=actor, text=text, source=source)}
        return self._save(actor, data, event_seq, event_ts, version)

    def _check(self, actor: str) -> dict[str, Any] | str:
        job = self.job
        try:
            event = check_event.latest(
                self.checks,
                principal=job.author,
                tenant=job.tenant,
                task=job.task,
                run=job.assignment,
                attempt=self.attempt,
            )
        except (OSError, ValueError):
            return "unknown"
        if (
            event
            and event["last_verified_stage"] == "check_exited"
            and (event["repo"], event["branch"], event["revision"])
            == (job.repo, job.branch, job.revision)
            and (event["tenant"], event["task"], event["run"], event["attempt"])
            == (job.tenant, job.task, job.assignment, self.attempt)
            and event["recorded_at"] <= self.memory.clock() < event["expires_at"]
            and "patch_id" not in event
            and self._allowed(actor, event["evidence_refs"])
        ):
            return dict(event, author=job.author)
        return "unknown"

    def hint(
        self,
        actor: str,
        work: Job,
        *,
        paths: tuple[str, ...] = (),
        symbol_refs: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        unknown = {"status": "unknown", "advisory_only": True}
        job = self.job
        if (work.tenant, work.repo) != (job.tenant, job.repo) or work.assignment == job.assignment:
            return unknown
        try:
            data = self._read(actor)
            if not data:
                return unknown
            shared = sorted(set(paths).intersection(data["paths"]))
            conflicts = sorted(set(symbol_refs).intersection(data["symbol_refs"]))
            if not (shared or conflicts or work.task == job.task):
                return unknown
            check = self._check(actor)
            if self.memory.current(job) is not True:
                return unknown
            now = int(self.memory.clock())
            if not data["event_ts"] <= now < data["expires_at"]:
                return unknown
            return dict(
                data,
                status="active",
                advisory_only=True,
                worker=job.author,
                task=job.task,
                branch=job.branch,
                revision=job.revision,
                shared_paths=shared,
                possible_symbol_conflicts=conflicts,
                separate_branches=work.branch != job.branch,
                pending_answer=bool(data["blocking_question"] and not data.get("answer")),
                last_verified_check=check,
                age_seconds=now - data["event_ts"],
            )
        except Exception:
            return unknown
