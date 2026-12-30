"""Trusted runner entry points for private notes and addressed task findings."""

import fcntl
import json
import os
import re
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from time import monotonic
from typing import Any, TextIO
from uuid import uuid4

from task_memory import Job, TaskMemory

Result = dict[str, Any]
_REQUESTED_PASS = 1
_REVIEWER_AT_SEND = 2


def _request(argv: list[str], stdin: TextIO, key: str) -> Result:
    match argv:
        case ["remember"] | ["send", _] | ["send", _, "--conclusion"]:
            op = "remember"
        case ["replace" | "withdraw", raw_version]:
            version = int(raw_version)
            # The maximum signed version is reserved for task memory deletion.
            if not 0 < version < 2**63 - 1 - (argv[0] == "replace"):
                raise ValueError
            if argv[0] == "withdraw":
                return dict(op="withdraw", id=key, version=version)
            op = "correct"
        case ["inspect"] | ["recall"]:
            return dict(op=argv[0], id=key)
        case _:
            raise ValueError
    raw = stdin.read(16385)
    if len(raw.encode()) > 16384:
        raise ValueError
    body = json.loads(raw)
    fields = {"text", "reason"}
    if op == "remember":
        fields.add("evidence_refs")
    if not isinstance(body, dict) or body.keys() != fields:
        raise ValueError
    # JSON escapes can introduce unpaired surrogates even on a UTF-8 stream.
    json.dumps(body, ensure_ascii=False).encode()
    if op == "correct":
        body["version"] = version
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
                        outcome = "unavailable"
                    else:
                        outcome = "pending"
                    # Synchronous pickup, denial, withdrawal or a newer edit wins.
                    version = result["version"]
                    db.execute(
                        "UPDATE handoffs SET status=?,notified=? "
                        "WHERE id=? AND version=? AND status='sending'",
                        (outcome, version if outcome == "pending" else 0, key, version),
                    )
                    row = db.execute(
                        "SELECT status FROM handoffs WHERE id=? AND version=?",
                        (key, result["version"]),
                    ).fetchone()
                    result["status"] = row[0] if row and row[0] != "sending" else "unavailable"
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
        db.execute(
            "CREATE TABLE IF NOT EXISTS handoff_withdrawals (id TEXT PRIMARY KEY, version INTEGER)"
        )
        inserted = 0
        if op == "remember":
            send = argv[0] == "send"
            target = argv[1] if send else None
            role = target == "reviewer"
            if role:
                target = self.reviewer
            if send and (not target or target == actor or target not in job.readers):
                return denied
            requested = _REQUESTED_PASS if role or len(argv) == 3 else 0
            gated = requested | (_REVIEWER_AT_SEND if send and target == self.reviewer else 0)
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
        # Match the original address and flag. Keep the original pass requirement
        # even if a named recipient has since stopped reviewing.
        if op == "remember" and (
            row[:2] != (target, role) or row[2] & _REQUESTED_PASS != requested
        ):
            return denied
        target, role, gated, version, status, notified = row
        if status == "pending" and notified != version:
            status = "unavailable"

        def update(state: str) -> Result:
            if (version, state) != row[3:5]:
                db.execute(
                    "UPDATE handoffs SET version=?,status=? WHERE id=?", (version, state, key)
                )
            return {"id": key, "version": version, "status": state}

        # Task memory commits retirement before cleanup, which can be interrupted.
        # Only an owner withdrawal in progress can turn that tombstone into a receipt.
        intent = db.execute("SELECT version FROM handoff_withdrawals WHERE id=?", (key,)).fetchone()
        if intent or op == "withdraw":
            retired = db.execute("SELECT 1 FROM retired WHERE id=?", (key,)).fetchone()
            if intent and retired:
                version, status = intent[0], "withdrawn"
                update(status)
            if intent:
                db.execute("DELETE FROM handoff_withdrawals WHERE id=?", (key,))
            if op == "withdraw" and not retired:
                db.execute(
                    "INSERT INTO handoff_withdrawals VALUES (?,?)", (key, request["version"])
                )
        if status == "withdrawn":
            if owner and (op == "inspect" or (op == "withdraw" and request["version"] == version)):
                return {"id": key, "version": version, "status": status}
            return denied
        active = target in job.readers and (not role or self.reviewer == target)
        bound = replace(job, readers=(target,) if active else ())
        try:
            needs_pass = gated or actor == self.reviewer
            ready = owner or not needs_pass or self.passed(job, actor) is True
        except Exception:
            ready = False
        record = self.memory.run(bound, actor, request)
        # Retry an unconfirmed correction only if that exact edit already landed.
        if (
            op == "correct"
            and record.get("error") == "stale_edit"
            and (version < request["version"] + 1 or status in ("unavailable", "sending"))
        ):
            current = self.memory.run(bound, actor, {"op": "inspect", "id": key})
            if current.get("version") == request["version"] + 1 and all(
                current[k] == request[k] for k in ("text", "reason")
            ):
                record = current
        if "error" in record:
            if op == "withdraw":
                db.execute("DELETE FROM handoff_withdrawals WHERE id=?", (key,))
            if record["error"] == "invalid_request" and inserted:
                db.execute("DELETE FROM handoffs WHERE id=?", (key,))
            if record["error"] in ("stale_edit", "invalid_request"):
                return record
            if not owner and status != "received":
                update("unavailable")
            return {"id": key, "version": version, "status": "unavailable"} if owner else denied
        if op == "withdraw":
            version = request["version"]
            return update("withdrawn")
        if record["version"] != version:
            version = record["version"]
            status = "unavailable" if target else "saved"
        if target and not active:
            status = "unavailable"
        if not owner:
            if not ready:
                return denied
            status = "received"
        if op in ("inspect", "recall"):
            result = update(status)
            if status == "sending":
                result["status"] = "unavailable"
            return result | {"text": record["text"], "reason": record["reason"]}
        if not target or status == "received":
            return update(status)
        if not active or "error" in self.memory.run(bound, target, {"op": "recall", "id": key}):
            return update("unavailable")
        if status == "pending":
            return update(status)
        if not gated and target == self.reviewer:
            # An unconfirmed send may first reach the recipient during review.
            db.execute("UPDATE handoffs SET gated=? WHERE id=?", (_REVIEWER_AT_SEND, key))
        return update("sending") | {"wake": target}


def _envelope(raw: bytes) -> tuple[str, list[str], StringIO]:
    data = json.loads(raw.decode())
    if not isinstance(data, dict) or data.keys() != {"id", "argv", "body"}:
        raise ValueError
    key, argv, body = data["id"], data["argv"], data["body"]
    if not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
        raise ValueError
    if key is None and argv[0] in ("remember", "send"):
        key = uuid4().hex
    if not isinstance(key, str):
        raise ValueError
    if argv[0] in ("inspect", "recall", "withdraw") and body is not None:
        raise ValueError
    return key, argv, StringIO(json.dumps(body, ensure_ascii=False, separators=(",", ":")))


def callback(
    runner: Handoff, authenticate: Callable[[str], tuple[Job, str] | None]
) -> ThreadingHTTPServer:
    """Bind a local CLI endpoint. Resolve the token against live scheduler state per POST."""

    def resolve(token: str) -> tuple[Job, str] | None:
        try:
            return authenticate(token)
        except Exception:
            return None

    class Handler(BaseHTTPRequestHandler):
        timeout = 15

        def handle_one_request(self) -> None:
            self.deadline = monotonic() + self.timeout
            super().handle_one_request()

        def log_message(self, format: str, *args: object) -> None:
            pass  # Never log worker input.

        def reply(self, status: int, result: Result) -> None:
            raw = json.dumps(result, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            auth = self.headers.get_all("Authorization", [])
            match = re.fullmatch(r"Bearer ([!-~]+)", auth[0]) if len(auth) == 1 else None
            if not match or resolve(match[1]) is None:
                return self.reply(401, {"error": "withheld"})
            try:
                lengths = self.headers.get_all("Content-Length", [])
                size = int(lengths[0]) if len(lengths) == 1 else 0
                if (
                    self.path != "/"
                    or self.headers.get_content_type() != "application/json"
                    or "Transfer-Encoding" in self.headers
                    or not 0 < size <= 32 * 1024
                ):
                    raise ValueError
                raw = bytearray()
                while len(raw) < size:
                    remaining = self.deadline - monotonic()
                    if remaining <= 0:
                        raise TimeoutError
                    self.connection.settimeout(remaining)
                    # read1 makes at most one socket read before we check the deadline again.
                    chunk = self.rfile.read1(size - len(raw))
                    if not chunk or monotonic() >= self.deadline:
                        raise ValueError
                    raw.extend(chunk)
                key, argv, stdin = _envelope(bytes(raw))
            except (ValueError, RecursionError, OSError):
                return self.reply(400, {"error": "invalid_request"})
            identity = resolve(match[1])
            if identity is None:
                return self.reply(401, {"error": "withheld"})
            try:
                result = runner.run(*identity, key, argv, stdin)
            except Exception:
                return self.reply(503, {"error": "unavailable"})
            self.reply(200, result)

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)
