"""One trusted, serial runner per project. Keep its ledger outside content restores."""

import json
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
from typing import Any

import httpx
from memory_proofs import Runner
from memory_review import Journal
from task_memory import Job, TaskMemory, _valid

STORES = (
    "briefs",
    "proposals",
    "source_links",
    "indexes",
    "caches",
    "delivered_references",
    "feedback",
    "extraction_queues",
    "derived_knowledge",
    "review_promotions",
    "review_history",
    "publications",
    "backups",
)
DENIED = {"error": "withheld"}
Result = dict[str, Any]


@dataclass(frozen=True)
class Store:
    # Count remaining copies after optional removal, or None without evidence.
    check: Callable[[str, bool], int | None]
    deadline: int | None = None
    external: bool = False


def review_history(journal: Journal, chains: dict[str, list[tuple[str, str, int]]]) -> Store:
    """Check all owner receipts, including closed or now invisible findings."""

    def count(key: str, purge: bool) -> int | None:
        if key not in chains:
            return None
        revisions = 0
        for topic, finding, version in chains[key]:
            receipt = journal.inspect(topic, finding, journal.book.owner_id)
            if receipt.version != version:
                return None
            revisions += receipt.version
        return revisions

    return Store(count)


def _tag(kind: str, value: str) -> bytes:
    return sha256(f"{kind}:{value}".encode()).digest()


class Admin:
    def __init__(
        self,
        memory: TaskMemory | Runner,
        project: tuple[str, str],
        authenticate: Callable[[str], str | None],
        approved: Callable[[str], bool],
        stores: dict[str, Store],
    ) -> None:
        if isinstance(memory, TaskMemory):

            def confirm(job: Job, actor: str, refs: tuple[str, ...]) -> bool:
                return memory.current(job) is True and all(
                    memory.can_read(job, actor, ref) is True for ref in refs
                )

            self.runner = Runner(memory, capture=True, confirm=confirm)
        else:
            self.runner = memory
        self.project = project
        self.authenticate = authenticate
        self.approved = approved
        self.stores = stores

    @property
    def memory(self) -> TaskMemory:
        return self.runner.memory

    def setup(self) -> None:
        self.memory.setup()
        with closing(sqlite3.connect(self.memory.database)) as db:
            db.executescript("""
                CREATE TABLE targets(id TEXT, tag BLOB, PRIMARY KEY(id,tag));
                CREATE TABLE blocks(tag BLOB PRIMARY KEY, action TEXT);
                CREATE TABLE history(id TEXT, version INTEGER, body TEXT, PRIMARY KEY(id,version));
                CREATE TABLE requests(id TEXT PRIMARY KEY, action TEXT);
                CREATE TRIGGER retire AFTER INSERT ON retired BEGIN
                    DELETE FROM history WHERE id=NEW.id;
                    DELETE FROM targets WHERE id=NEW.id;
                    INSERT OR IGNORE INTO requests VALUES(NEW.id,'withdraw');
                END;
            """)

    def run(self, token: str, job: Job, request: Result) -> Result:
        """The runner supplies scope and initial ID. Export exactly one authorized chain."""
        actor = self.authenticate(token)
        if not actor or (job.tenant, job.repo) != self.project:
            return DENIED.copy()
        op = request.get("op")
        if op in ("inspect", "export"):
            request = request | {"op": "inspect" if actor == job.author else "recall"}
        if not _valid(request):
            return {"error": "invalid_request"}
        key = request["id"]
        with closing(sqlite3.connect(self.memory.database)) as db, db:
            db.execute("PRAGMA secure_delete=ON")
            if op == "remember" and actor == job.author:
                if db.execute("SELECT 1 FROM retired WHERE id=?", (key,)).fetchone():
                    return DENIED.copy()
                tags = {_tag("subject", actor), _tag("project", "")}
                tags.update(_tag("source", ref) for ref in (job.repo, *request["evidence_refs"]))
                previous = {
                    row[0] for row in db.execute("SELECT tag FROM targets WHERE id=?", (key,))
                }
                if previous and previous != tags:
                    return DENIED.copy()
                if not previous:
                    if any(tag in tags for (tag,) in db.execute("SELECT tag FROM blocks")):
                        return DENIED.copy()
                    db.executemany("INSERT INTO targets VALUES (?,?)", ((key, t) for t in tags))
                    db.commit()  # Index even an unacknowledged first write.
            if (
                op != "withdraw"
                and db.execute(
                    "SELECT 1 FROM targets JOIN blocks USING(tag) WHERE id=?", (key,)
                ).fetchone()
            ):
                if request["op"] == "inspect":
                    self.runner.run(job, actor, request)  # Retire on closure without disclosure.
                return DENIED.copy()
            if op == "withdraw":
                # Only an exact retry can recover a lost acknowledgement after retirement.
                receipt = _tag(
                    "withdraw", json.dumps([actor, asdict(job), request], sort_keys=True)
                )
                db.execute("CREATE TABLE IF NOT EXISTS withdrawals(receipt BLOB PRIMARY KEY)")
                if db.execute("SELECT 1 FROM withdrawals WHERE receipt=?", (receipt,)).fetchone():
                    return {"status": "withdrawn", "id": key}
                # A rolled-back document must not make an obsolete request valid again.
                latest = db.execute(
                    "SELECT max(version) FROM history WHERE id=?", (key,)
                ).fetchone()[0]
                if latest is not None and request["version"] < latest:
                    # Preserve the runner's ownership checks with a version outside int64.
                    return self.runner.run(job, actor, request | {"version": 2**63})
                result = self.runner.run(job, actor, request)
                if result.get("status") == "withdrawn":
                    db.execute("INSERT INTO withdrawals VALUES (?)", (receipt,))
                return result
            record = self.runner.run(job, actor, request)
            if "error" in record:
                return record
            chain = [
                json.loads(body)
                for (body,) in db.execute(
                    "SELECT body FROM history WHERE id=? ORDER BY version", (key,)
                )
            ]
            # Corrections preserve evidence, scope and the original audience.
            if chain and any(chain[-1][k] != record[k] for k in ("readers", "evidence_refs")):
                return DENIED.copy()
            if record["version"] == len(chain) + 1:
                db.execute(
                    "INSERT INTO history VALUES (?,?,?)",
                    (key, record["version"], json.dumps(record, ensure_ascii=False)),
                )
                chain.append(record)
            elif not chain or chain[-1] != record:
                return DENIED.copy()
            if op in ("inspect", "export"):
                return dict(
                    record,
                    history=chain,
                    deadline=min(job.expires_at, record["expires_at"]),
                    source_valid=True,
                    review="unreviewed",
                    derivation="task_finding",
                )
            return record

    def control(self, token: str, action: str, kind: str, value: str = "") -> Result:
        """Commit denial before attempting any network cleanup."""
        if self.authenticate(token) != "operator":
            return DENIED.copy()
        if action not in ("pause", "resume", "opt_out", "delete"):
            return DENIED.copy()
        if kind not in ("record", "subject", "source", "project") or (
            (kind == "project") != (value == "")
            or (kind == "subject" and self.approved(value) is not True)
            or (
                kind == "record"
                and (action != "delete" or not _valid({"id": value, "op": "recall"}))
            )
        ):
            return DENIED.copy()
        tag = _tag(kind, value)
        with closing(sqlite3.connect(self.memory.database)) as db, db:
            db.execute("PRAGMA secure_delete=ON")
            db.execute("BEGIN IMMEDIATE")
            if action == "resume":
                db.execute("DELETE FROM blocks WHERE tag=? AND action='pause'", (tag,))
            elif action in ("pause", "opt_out") or kind == "source":
                db.execute(
                    "INSERT INTO blocks VALUES(?,?) ON CONFLICT DO UPDATE "
                    "SET action=excluded.action WHERE action='pause'",
                    (tag, action),
                )
            if action == "delete":
                ids = (
                    [(value,)]
                    if kind == "record"
                    else db.execute("SELECT id FROM targets WHERE tag=?", (tag,)).fetchall()
                )
                for row in ids:
                    db.execute("INSERT OR REPLACE INTO requests VALUES(?,'delete')", row)
                    db.execute("DELETE FROM pending WHERE id=?", row)
                    db.execute("INSERT OR IGNORE INTO retired(id) VALUES(?)", row)
        return {"requested": action, "confirmed": True}

    def audit(self, token: str, *, retry: bool = False) -> Result:
        """Recheck every tombstone even after an earlier successful purge."""
        if self.authenticate(token) != "operator":
            return DENIED.copy()
        report: Result = {}
        with closing(sqlite3.connect(self.memory.database)) as db:

            def history(key: str, purge: bool) -> int:
                return int(
                    db.execute("SELECT count(*) FROM history WHERE id=?", (key,)).fetchone()[0]
                )

            stores = dict.fromkeys(STORES, Store(lambda *_: None)) | self.stores
            stores.update(active=Store(self._active), history=Store(history))
            for key, action in db.execute("SELECT id,action FROM requests").fetchall():
                checks = {}
                for name, store in stores.items():
                    retained = name in ("review_history", "publications", "backups")
                    copies = None
                    try:
                        count = store.check(key, retry and not retained)
                        if type(count) is int and count >= 0:
                            copies = count
                        outcome = (
                            "unknown" if copies is None else "retained" if copies else "purged"
                        )
                    except (TimeoutError, httpx.TimeoutException):
                        outcome = "unknown"
                    except Exception:
                        outcome = "failed"
                    checks[name] = dict(
                        outcome=outcome,
                        copies=copies,
                        deadline=store.deadline,
                        reason="retention" if retained else "cleanup",
                        processor=outcome if store.external else "local",
                    )
                report[key] = dict(
                    requested=action,
                    confirmed=True,
                    stores=checks,
                    outstanding=[n for n, check in checks.items() if check["outcome"] != "purged"],
                )
        return report

    def _active(self, key: str, retry: bool) -> int | None:
        if retry:
            with closing(sqlite3.connect(self.memory.database)) as db:
                with db:
                    db.execute("UPDATE retired SET deleted=0, copies_removed=0 WHERE id=?", (key,))
                self.memory.cleanup(key)
                if db.execute("SELECT 1 FROM retired WHERE id=? AND deleted=1", (key,)).fetchone():
                    return 0
        # A filtered read can prove presence but never absence.
        return 1 if self.memory._fetch(key) is not None else None
