"""One trusted runner, one private database and one closed fyrr namespace."""

import hashlib
import json
import re
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing, suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import httpx

from fyrr_client import Client, FyrrError
from fyrr_client.models import WriteRequest


@dataclass(frozen=True)
class Job:
    tenant: str
    repo: str
    branch: str
    revision: str
    task: str
    assignment: str
    author: str
    expires_at: int
    readers: tuple[str, ...] = ()


Confirm = Callable[[Job, str, tuple[str, ...]], bool]


def _string(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip()) and "\0" not in value


def _valid(request: dict[str, Any]) -> bool:
    fields = {"op", "id"}
    op = request.get("op")
    if not isinstance(request.get("id"), str) or not re.fullmatch("[a-z0-9-]{1,64}", request["id"]):
        return False
    if op in ("correct", "withdraw"):
        fields.add("version")
        if type(request.get("version")) is not int or request["version"] < 1:
            return False
    if op in ("remember", "correct"):
        fields.update(("text", "reason"))
        if not _string(request.get("text")) or not _string(request.get("reason")):
            return False
    if op == "remember":
        fields.add("evidence_refs")
        refs = request.get("evidence_refs")
        if not isinstance(refs, list) or not refs or not all(map(_string, refs)):
            return False
    return (
        op in ("remember", "inspect", "correct", "recall", "withdraw") and request.keys() == fields
    )


@dataclass
class TaskMemory:
    client: Client
    namespace: str
    reader: str
    database: Path
    current: Callable[[Job], bool]
    can_read: Callable[[Job, str, str], bool]
    clock: Callable[[], float] = time.time

    def __post_init__(self) -> None:
        if not self.namespace.startswith("task-memory-"):
            raise ValueError("Expected a dedicated task-memory- namespace")

    def setup(self) -> None:
        """Provision once. A settings-only write cannot issue retry keys."""
        self.client.write(
            self.namespace,
            {
                "settings": {"write_api": {"open": False}, "attributes": {"version": "int"}},
                "deletes": ["_bootstrap"],
            },
        )
        with closing(sqlite3.connect(self.database)) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS retired (id TEXT PRIMARY KEY, "
                "deleted INTEGER DEFAULT 0, copies_removed INTEGER DEFAULT 0)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS pending (id TEXT PRIMARY KEY, scope TEXT, "
                "expires_at INTEGER, digest BLOB)"
            )

    def _fetch(self, key: str) -> dict[str, Any] | None:
        page = self.client.fetch(
            self.namespace,
            {
                "source_id": "_api",
                "root_id": key,
                "consistency": "strong",
            },
        )
        if not page["documents"]:
            return None
        record: dict[str, Any] = json.loads(page["documents"][0]["records"][0]["text"])
        if record["kind"] != "task_finding" or record["id"] != key:
            raise ValueError("Unexpected document")
        return record

    def _write(self, body: WriteRequest) -> bool:
        body["idempotency_key"] = self.client.issue_write_key(self.namespace)["idempotency_key"]
        try:
            result = self.client.write(self.namespace, body)
        except (httpx.TransportError, FyrrError) as error:
            if isinstance(error, FyrrError) and error.code not in (
                "outcome_unknown",
                "unavailable",
            ):
                raise
            result = self.client.write(self.namespace, body)
        return not result.get("skipped")

    def cleanup(self, key: str) -> None:
        """Retry independently of disclosure. Only the retention owner confirms copies."""
        with closing(sqlite3.connect(self.database)) as db, db:
            if not db.execute("SELECT 1 FROM retired WHERE id=? AND deleted=0", (key,)).fetchone():
                return
            if (
                self._write(
                    {
                        "deletes": [key],
                        "conditions": {key: {"field": "version", "op": "lt", "value": 2**63 - 1}},
                    }
                )
                and self._fetch(key) is None
            ):
                db.execute("UPDATE retired SET deleted=1 WHERE id=?", (key,))

    def run(
        self, job: Job, actor: str, request: dict[str, Any], *, confirm: Confirm | None = None
    ) -> dict[str, Any]:
        """Only the runner supplies job, actor and the initial stable ID."""
        try:
            if not _valid(request):
                return {"error": "invalid_request"}
            with closing(sqlite3.connect(self.database)) as db, db:
                db.execute("PRAGMA secure_delete=ON")
                db.execute("BEGIN IMMEDIATE")
                return self._run(db, job, actor, request, confirm)
        except (FyrrError, httpx.HTTPError, sqlite3.Error, ValueError, KeyError, TypeError):
            return {"error": "unavailable"}

    def _run(
        self,
        db: sqlite3.Connection,
        job: Job,
        actor: str,
        request: dict[str, Any],
        confirm: Confirm | None,
    ) -> dict[str, Any]:
        key, op = request["id"], request["op"]
        denied = {"error": "withheld"}
        if db.execute("SELECT 1 FROM retired WHERE id=?", (key,)).fetchone():
            return denied
        if actor != job.author and (op != "recall" or actor not in job.readers):
            return denied
        record = self._fetch(key)
        scope = asdict(job)
        scope.pop("readers")
        scope.pop("expires_at")
        deadline = job.expires_at

        def retire() -> None:
            db.execute("DELETE FROM pending WHERE id=?", (key,))
            db.execute("INSERT INTO retired(id) VALUES (?)", (key,))
            db.commit()  # A failed delete must never roll back denial.
            with suppress(FyrrError, httpx.HTTPError, sqlite3.Error):
                self.cleanup(key)

        def live() -> bool:
            try:
                active = self.current(job)
            except Exception:
                active = None
            if active is False:
                retire()
                return False
            return before_deadline() and active is True

        def before_deadline() -> bool:
            try:
                now = self.clock()
            except Exception:
                return False
            if now >= deadline:
                retire()
                return False
            return now < deadline

        pending = None
        if record is None:
            pending = db.execute(
                "SELECT scope, expires_at, digest FROM pending WHERE id=?", (key,)
            ).fetchone()
            if pending:
                if pending[0] != json.dumps(scope):
                    return denied
                deadline = min(deadline, pending[1])
            elif op != "remember":
                return denied
        else:
            if actor not in record["readers"] or any(record[k] != v for k, v in scope.items()):
                return denied
            deadline = min(deadline, record["expires_at"])

        # Withdrawal discloses no content, even if the author's source access has ended.
        if op == "withdraw":
            if record is not None and request["version"] != record["version"]:
                return {"error": "stale_edit"}
            retire()
            return {"status": "withdrawn", "id": key}
        if record is None:
            if op != "remember":
                if op == "inspect":
                    live()  # A closed job must also retire an unacknowledged first write.
                return denied
            record = {
                "kind": "task_finding",
                "id": key,
                **scope,
                "readers": list(dict.fromkeys((job.author, *job.readers))),
                "expires_at": job.expires_at,
                "evidence_refs": list(request["evidence_refs"]),
                "version": 0,
            }

        def allowed() -> bool:
            try:
                granted = all(
                    self.can_read(job, actor, ref) is True
                    for ref in (job.repo, *record["evidence_refs"])
                )
            except Exception:
                granted = False
            return live() and granted

        def disclose() -> dict[str, Any]:
            if confirm is not None:
                try:
                    granted = confirm(job, actor, (job.repo, *record["evidence_refs"]))
                except Exception:
                    granted = False
                if not before_deadline() or granted is not True:
                    return denied
            return record

        if not allowed():
            return denied
        version = record["version"]
        if request.get("version", version) != version:
            return {"error": "stale_edit"}
        if op in ("remember", "correct"):
            if op == "remember" and version:
                if version == 1 and all(
                    record[k] == request[k] for k in ("text", "reason", "evidence_refs")
                ):
                    return disclose()
                return {"error": "stale_edit"}
            record.update(
                text=request["text"],
                reason=request["reason"],
                version=version + 1,
                supersedes=version or None,
            )
            text = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
            if len(text.encode()) > 16384:
                return {"error": "invalid_request"}
            if not version:
                digest = hashlib.sha256(text.encode()).digest()
                if pending and pending[2] != digest:
                    return {"error": "stale_edit"}
                if not pending:
                    # Persist ownership before a timeout or crash can leave a write in flight.
                    db.execute(
                        "INSERT INTO pending VALUES (?, ?, ?, ?)",
                        (key, json.dumps(scope), deadline, digest),
                    )
                    db.commit()
                    db.execute("BEGIN IMMEDIATE")
                    if not db.execute("SELECT 1 FROM pending WHERE id=?", (key,)).fetchone():
                        return denied
            if not self._write(
                {
                    "upserts": [
                        {"id": key, "version": version + 1, "readers": [self.reader], "text": text}
                    ],
                    "conditions": {
                        key: {"field": "version", "op": "lt", "value": {"row": "version"}}
                    },
                }
            ):
                return {"error": "stale_edit"}
            if self._fetch(key) != record:
                return {"error": "unavailable"}
            db.execute("DELETE FROM pending WHERE id=?", (key,))
            if not allowed():
                return denied
        return disclose()
