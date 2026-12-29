"""Trusted runner entry points for private notes and addressed task findings."""

import fcntl
import json
import os
import re
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, replace
from typing import Any, TextIO

from task_memory import Job, TaskMemory

Result = dict[str, Any]


def _request(argv: list[str], stdin: TextIO, key: str) -> Result:
    match argv:
        case ["remember"] | ["send", _] | ["send", _, "--conclusion"]:
            op = "remember"
        case ["replace", _]:
            op = "correct"
        case ["withdraw", version]:
            return dict(op="withdraw", id=key, version=int(version))
        case ["inspect"] | ["recall"]:
            return dict(op=argv[0], id=key)
        case _:
            raise ValueError
    raw = stdin.read(16385)
    if len(raw) > 16384:
        raise ValueError
    body = json.loads(raw)
    fields = {"text", "reason"}
    if op == "remember":
        fields.add("evidence_refs")
    if not isinstance(body, dict) or body.keys() != fields:
        raise ValueError
    if op == "correct":
        body["version"] = int(argv[1])
    return dict(op=op, id=key, **body)


@dataclass
class Handoff:
    memory: TaskMemory
    reviewer: str | None
    passed: Callable[[Job, str], bool]
    inbox: Callable[[str], Callable[[str], None]]

    def __post_init__(self) -> None:
        info = self.memory.database.parent.stat()
        if info.st_uid != os.geteuid() or info.st_mode & 0o777 != 0o700:
            raise PermissionError("runner needs a private directory")

    def run(self, job: Job, actor: str, key: str, argv: list[str], stdin: TextIO) -> Result:
        """Only argv and stdin come from the worker. The runner binds the reference."""
        try:
            if not re.fullmatch("[0-9a-f]{32}", key):
                raise ValueError
            request = _request(argv, stdin, key)
        except (ValueError, RecursionError, OSError):
            return {"error": "invalid_request"}
        owner = actor == job.author
        denied = {"error": "withheld"}
        if not owner and argv != ["recall"]:
            return denied
        database = self.memory.database
        try:
            with closing(sqlite3.connect(database, isolation_level=None)) as db:
                db.execute("PRAGMA secure_delete=ON")
                # TaskMemory uses its own SQLite transactions. Serialize across those
                # commits, but never hold the lock while waking a synchronous receiver.
                with database.with_name(database.name + ".lock").open("a") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    result = self._run(db, job, actor, request, argv)
                target = result.pop("wake", None)
                if target:
                    try:
                        self.inbox(target)(key)
                    except Exception:
                        db.execute(
                            "UPDATE handoffs SET status='unavailable' "
                            "WHERE id=? AND version=? AND status='pending'",
                            (key, result["version"]),
                        )
                    else:
                        db.execute(
                            "UPDATE handoffs SET notified=version WHERE id=? AND version=?",
                            (key, result["version"]),
                        )
                    row = db.execute(
                        "SELECT status FROM handoffs WHERE id=? AND version=?",
                        (key, result["version"]),
                    ).fetchone()
                    result["status"] = row[0] if row else "unavailable"
                return result
        except (sqlite3.Error, OSError):
            return {"error": "unavailable"} if owner else denied

    def _run(
        self, db: sqlite3.Connection, job: Job, actor: str, request: Result, argv: list[str]
    ) -> Result:
        key, op = request["id"], request["op"]
        denied = {"error": "withheld"}
        owner = actor == job.author
        scope = json.dumps(
            [job.tenant, job.repo, job.task, job.assignment, job.branch, job.revision, job.author]
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS handoffs (id TEXT PRIMARY KEY, scope TEXT, "
            "target TEXT, role INTEGER, gated INTEGER, version INTEGER, "
            "status TEXT, notified INTEGER)"
        )
        inserted = 0
        if op == "remember":
            send = argv[0] == "send"
            role = send and argv[1] == "reviewer"
            target = self.reviewer if role else argv[1] if send else None
            if send and (not target or target == actor or target not in job.readers):
                return denied
            gated = role or len(argv) == 3
            # Reserve the original route before the first possibly ambiguous write.
            inserted = db.execute(
                "INSERT OR IGNORE INTO handoffs VALUES (?,?,?,?,?,0,'unavailable',0)",
                (key, scope, target, role, gated),
            ).rowcount
        row = db.execute(
            "SELECT target,role,gated,version,status,notified FROM handoffs WHERE id=? AND scope=?",
            (key, scope),
        ).fetchone()
        if not row or (not owner and actor != row[0]):
            return denied
        if op == "remember" and row[:3] != (target, role, gated):
            return denied
        target, role, gated, version, status, notified = row

        def update(state: str) -> Result:
            db.execute("UPDATE handoffs SET version=?,status=? WHERE id=?", (version, state, key))
            return {"id": key, "version": version, "status": state}

        if status == "withdrawn":
            if owner and (op == "inspect" or (op == "withdraw" and request["version"] == version)):
                return {"id": key, "version": version, "status": status}
            return denied
        active = target in job.readers and (not role or self.reviewer == target)
        bound = replace(job, readers=(target,) if active else ())
        try:
            ready = owner or not gated or self.passed(job, actor) is True
        except Exception:
            ready = False
        record = self.memory.run(bound, actor, request)
        if "error" in record:
            if record["error"] == "invalid_request" and inserted:
                db.execute("DELETE FROM handoffs WHERE id=?", (key,))
            if record["error"] in ("stale_edit", "invalid_request"):
                return record
            failed = update("unavailable")
            return failed if owner else denied
        if op == "withdraw":
            version = request["version"]
            return update("withdrawn")
        if record["version"] != version:
            version = record["version"]
            status = "pending" if target else "saved"
        if target and not active:
            status = "unavailable"
        if not owner:
            if not ready:
                return denied
            status = "received"
        if op in ("inspect", "recall"):
            return update(status) | {"text": record["text"], "reason": record["reason"]}
        if not target or status == "received":
            return update(status)
        if not active or "error" in self.memory.run(bound, target, {"op": "recall", "id": key}):
            return update("unavailable")
        if status == "pending" and notified == version:
            return update(status)
        return update("pending") | {"wake": target}
