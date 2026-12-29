"""One trusted runner with one saved brief. Serialize calls and restore offline."""

import secrets
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from typing import Any

from task_memory import Job, TaskMemory


@dataclass
class Runner:
    memory: TaskMemory
    capture: bool
    # The only cached page is a pointer. Never retain text, grants or counts.
    page: tuple[str, str, str, int] | None = field(default=None, init=False)

    def run(self, job: Job, actor: str, request: dict[str, Any]) -> dict[str, Any]:
        """The runner supplies job, actor and initial IDs as for TaskMemory.run."""
        if not self.capture and request.get("op") in ("remember", "correct"):
            return {"error": "withheld"}
        result = self.memory.run(job, actor, request)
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

    def purge_restored(self) -> None:
        """Replay even completed deletes against the new store before reopening."""
        self.page = None
        with closing(sqlite3.connect(self.memory.database)) as db:
            with db:
                db.execute("UPDATE retired SET deleted=0, copies_removed=0")
            for (key,) in db.execute("SELECT id FROM retired").fetchall():
                self.memory.cleanup(key)
            if db.execute("SELECT 1 FROM retired WHERE deleted=0").fetchone():
                raise RuntimeError("Restore still contains unconfirmed deletes")
