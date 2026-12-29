"""One trusted runner with one saved brief. Serialize calls and restore offline."""

import hashlib
import json
import secrets
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from typing import Any

from task_memory import Confirm, Job, TaskMemory


def _digest(record: dict[str, Any]) -> bytes:
    return hashlib.sha256(json.dumps(record, sort_keys=True).encode()).digest()


def _restoring(db: sqlite3.Connection) -> bool:
    return (
        db.execute("SELECT 1 FROM sqlite_master WHERE name='restore_expected'").fetchone()
        is not None
    )


@dataclass
class Runner:
    memory: TaskMemory
    capture: bool
    confirm: Confirm | None = None
    # The only cached page is a pointer. Never retain text, grants or counts.
    page: tuple[str, str, str, int] | None = field(default=None, init=False)

    def run(self, job: Job, actor: str, request: dict[str, Any]) -> dict[str, Any]:
        """The runner supplies job, actor and initial IDs as for TaskMemory.run."""
        if not self.capture and request.get("op") in ("remember", "correct"):
            return {"error": "withheld"}
        if request.get("op") != "withdraw":
            try:
                with closing(sqlite3.connect(self.memory.database)) as db:
                    if not callable(self.confirm) or _restoring(db):
                        self.page = None
                        return {"error": "withheld"}
            except sqlite3.Error:
                self.page = None
                return {"error": "unavailable"}
        result = self.memory.run(job, actor, request, confirm=self.confirm)
        if (
            self.page
            and self.page[2] == request.get("id")
            and result.get("version") != self.page[3]
        ):
            self.page = None
        return result

    def save_page(self, job: Job, actor: str, key: str) -> str | None:
        record = self.run(job, actor, {"op": "recall", "id": key})
        if "error" in record:
            return None
        cursor = secrets.token_urlsafe()
        self.page = cursor, actor, key, record["version"]
        return cursor

    def brief(self, job: Job, actor: str, cursor: str) -> dict[str, str]:
        if self.page and self.page[:2] == (cursor, actor):
            _, _, key, version = self.page
            record = self.run(job, actor, {"op": "recall", "id": key})
            if record.get("version") == version:
                return {"text": record["text"]}
        return {"error": "withheld"}

    def begin_restore(self, active: Iterable[dict[str, Any]]) -> None:
        """Before switching stores, pin independently confirmed active findings."""
        self.page = None
        with closing(sqlite3.connect(self.memory.database)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            expected = [(row["id"], _digest(row)) for row in active]
            if _restoring(db):
                if (
                    sorted(expected)
                    != db.execute("SELECT id, digest FROM restore_expected ORDER BY id").fetchall()
                ):
                    raise RuntimeError("Restore already in progress with different findings")
            else:
                db.execute("CREATE TABLE restore_expected (id TEXT PRIMARY KEY, digest BLOB)")
                db.executemany("INSERT INTO restore_expected VALUES (?, ?)", expected)
            db.execute("UPDATE retired SET deleted=0, copies_removed=0")

    @contextmanager
    def _open_restore(self) -> Iterator[sqlite3.Connection]:
        uri = self.memory.database.resolve().as_uri() + "?mode=rw"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            if not _restoring(db):
                raise RuntimeError("Call begin_restore first")
            self.page = None
            yield db

    def correct_restore(self, active: Iterable[dict[str, Any]]) -> None:
        """Replace an incorrect list offline without lifting the restore gate."""
        with self._open_restore() as db, db:
            db.execute("DELETE FROM restore_expected")
            db.executemany(
                "INSERT INTO restore_expected VALUES (?, ?)",
                ((row["id"], _digest(row)) for row in active),
            )

    def purge_restored(self) -> None:
        """Keep workers closed across failures until every remaining finding matches."""
        with self._open_restore() as db:
            for (key,) in db.execute("SELECT id FROM retired WHERE deleted=0").fetchall():
                self.memory.cleanup(key)
            if db.execute("SELECT 1 FROM retired WHERE deleted=0").fetchone():
                raise RuntimeError("Restore still contains unconfirmed deletes")
            # A withdrawal during recovery still takes precedence.
            expected = db.execute(
                "SELECT id, digest FROM restore_expected WHERE id NOT IN (SELECT id FROM retired)"
            ).fetchall()
            counts = self.memory.client.aggregate(
                self.memory.namespace, {"aggregations": [{"op": "count"}], "consistency": "strong"}
            )
            if counts["groups"][0]["values"] != [len(expected)]:
                raise RuntimeError("Unexpected active findings")
            for key, digest in expected:
                record = self.memory._fetch(key)
                if record is None or _digest(record) != digest:
                    raise RuntimeError("Reconcile active finding before reopening")
            db.execute("DROP TABLE restore_expected")
