"""Latest-only checkpoints for the trusted Linux runner."""

import json
import os
import re
import sqlite3
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from typing import Any

import httpx

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchDocument, FetchWindow

check_event = import_module("recovery.check_event")
FIELDS = {
    "goal",
    "known_changes",
    "attempted_actions",
    "decisions",
    "dead_ends",
    "missing_evidence",
    "open_questions",
    "next_steps",
}
Data = dict[str, Any]


def _encode(data: object) -> bytes:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _validate(field: str, entry: Data) -> None:
    keys = {"text", "state", "evidence_refs"}
    if field == "decisions":
        keys.add("reason")
    if field == "dead_ends":
        keys.add("counterexample")
    if not (
        field in FIELDS
        and set(entry) == keys
        and entry["state"] in ("reported", "inferred")
        and all(isinstance(entry[k], str) and entry[k].strip() for k in keys - {"evidence_refs"})
        and isinstance(entry["evidence_refs"], list)
        and entry["evidence_refs"]
        and all(
            isinstance(ref, str) and re.fullmatch("[0-9a-f]{32}", ref)
            for ref in entry["evidence_refs"]
        )
    ):
        raise ValueError("invalid entry")


@dataclass(frozen=True)
class Branch:
    store: Path
    tenant: str
    task: str
    run: str
    branch: str
    owner: str
    attempt: int
    deadline: int

    @property
    def key(self) -> str:
        return sha256(_encode([self.tenant, self.task, self.run, self.branch])).hexdigest()

    def assignment(self, principal: str) -> str:
        """A scheduler-owned row readable only by this assigned identity."""
        return "assignment-" + sha256(_encode([self.key, principal])).hexdigest()

    @property
    def path(self) -> Path:
        return self.store / (self.key + ".sqlite")

    @contextmanager
    def _transaction(self) -> Iterator[tuple[sqlite3.Connection, Data]]:
        info = self.store.stat()
        if info.st_uid != os.geteuid() or info.st_mode & 0o777 != 0o700:
            raise PermissionError("private store required")
        os.close(os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS head (id INTEGER PRIMARY KEY, body BLOB)")
            db.execute("CREATE TABLE IF NOT EXISTS seen (id TEXT PRIMARY KEY, digest BLOB, v INT)")
            row = db.execute("SELECT body FROM head WHERE id=1").fetchone()
            data = (
                json.loads(row[0])
                if row
                else {
                    "owner": self.owner,
                    "attempt": self.attempt,
                    "deadline": self.deadline,
                    "brief": {"version": 0, "uncommitted_patch_retained": False},
                }
            )
            if (data["owner"], data["attempt"]) != (self.owner, self.attempt):
                raise PermissionError("wrong branch assignment")
            yield db, data

    def _check(self) -> Data | None:
        event: Data | None = check_event.latest(
            self.store,
            principal=self.owner,
            tenant=self.tenant,
            task=self.task,
            run=self.run,
            attempt=self.attempt,
        )
        if event and event["branch"] != self.branch:
            raise ValueError("wrong check branch")
        return event

    def _live(self, reader: Client, principal: str, data: Data) -> bool:
        if time.time() >= min(self.deadline, data["expires"]):
            raise PermissionError("expired")
        assignment = self.assignment(principal)
        docs: list[FetchDocument] = [{"source_id": "_api", "root_id": assignment}]
        for ref, (record, revision, _) in data["pins"].items():
            window = FetchWindow(record_id=record, revision=revision, start=0, end=1)
            docs.append({"source_id": "_api", "root_id": ref, "window": window})
        page = reader.fetch(self.tenant, {"documents": docs, "consistency": "strong"})
        visible = {d["root_id"] for d in page["documents"] if d["records"]}
        if (
            page["metadata"]["stale_version"]
            or page["next_cursor"]
            or assignment not in visible
            or time.time() >= min(self.deadline, data["expires"])
        ):
            raise PermissionError("unavailable")
        return not page["document_changed"] and visible == {d["root_id"] for d in docs}

    def _current(self, data: Data) -> Data:
        """Join a later runner acknowledgement only to evidence just checked by the reader."""
        brief: Data = data["brief"]
        previous = brief["verified_outcomes"]
        check = self._check()
        if check == previous:
            return brief
        if (
            not check
            or (previous and check["event_seq"] <= previous["event_seq"])
            or not set(check["evidence_refs"]) <= data["pins"].keys()
        ):
            raise PermissionError("incompatible check")
        current = brief | {"verified_outcomes": check}
        if len(_encode(current)) > 8192:
            raise PermissionError("brief too large")
        data["expires"] = min(data["expires"], check["expires_at"])
        return current

    def checkpoint(
        self,
        reader: Client,
        version: int,
        event_id: str,
        event_seq: int,
        changes: dict[str, Data],
        pins: dict[str, tuple[str, str, int]],
    ) -> int:
        """Apply approved section replacements and the current runner observation."""
        if not (check_event._identifier(event_id) and check_event._positive(event_seq)):
            raise ValueError("invalid event")
        digest = sha256(_encode([event_seq, changes, pins])).digest()
        with self._transaction() as (db, data):
            replay = db.execute("SELECT digest,v FROM seen WHERE id=?", (event_id,)).fetchone()
            if replay:
                if replay[0] != digest:
                    raise ValueError("conflicting replay")
                return int(replay[1])
            brief = data["brief"]
            current = type(version) is int and version == brief["version"]
            if not current or event_seq <= data.get("seq", 0):
                raise ValueError("stale_version")
            for field, entry in changes.items():
                _validate(field, entry)
                brief[field] = entry
            check = self._check()
            brief.update(version=version + 1, verified_outcomes=check)
            refs = {ref for k in FIELDS & brief.keys() for ref in brief[k]["evidence_refs"]}
            if check:
                refs.update(check["evidence_refs"])
            if "goal" not in brief or refs != pins.keys() or len(refs) > 4:
                raise ValueError("missing goal or invalid references")
            for ref, pin in pins.items():
                old = data.get("pins", {}).get(ref)
                if not check_event._positive(pin[2]) or (old and old != list(pin)):
                    raise ValueError("invalid or retargeted pin")
            deadline = min(self.deadline, data["deadline"])
            expires = min(deadline, *(pin[2] for pin in pins.values()))
            data.update(
                seq=event_seq,
                pins=pins,
                deadline=deadline,
                link=None,
                expires=min(expires, check["expires_at"]) if check else expires,
            )
            if len(_encode(data)) > 8192:
                raise ValueError("brief too large")
            if not self._live(reader, self.owner, data) or self._check() != check:
                raise PermissionError("unavailable")
            db.execute("INSERT INTO seen VALUES (?,?,?)", (event_id, digest, version + 1))
            db.execute("REPLACE INTO head VALUES (1,?)", (_encode(data),))
            return version + 1

    def handoff(self, reader: Client, version: int, recipient: str, until: int) -> None:
        with self._transaction() as (db, data):
            if not check_event._positive(version) or data["brief"]["version"] != version:
                raise ValueError("stale_version")
            if not self._live(reader, self.owner, data):
                raise PermissionError("unavailable")
            self._current(data)
            if not (
                check_event._identifier(recipient)
                and check_event._positive(until)
                and time.time() < until
            ):
                raise ValueError("invalid link")
            data["link"] = [recipient, min(until, data["expires"])]
            db.execute("REPLACE INTO head VALUES (1,?)", (_encode(data),))

    def resume(self, reader: Client, principal: str, version: int | None = None) -> Data | None:
        try:
            if not self.path.exists():
                return None
            with self._transaction() as (db, data):
                brief: Data = data["brief"]
                if not brief["version"] or version not in (None, brief["version"]):
                    return None
                until = data["expires"]
                if principal != self.owner:
                    link = data["link"]
                    if not check_event._positive(version) or not link or link[0] != principal:
                        return None
                    until = link[1]
                if time.time() >= until:
                    return None
                if self._live(reader, principal, data):
                    expires = data["expires"]
                    current = self._current(data)
                    if data["expires"] < expires:
                        # Remember the shorter lifetime even after latest() stops returning it.
                        db.execute("REPLACE INTO head VALUES (1,?)", (_encode(data),))
                    return current if time.time() < min(until, data["expires"]) else None
                # A published revocation invalidates delivery even if access returns later.
                data["link"] = None
                if principal == self.owner:
                    data["expires"] = 0
                db.execute("REPLACE INTO head VALUES (1,?)", (_encode(data),))
        except (OSError, sqlite3.Error, ValueError, FyrrError, httpx.HTTPError):
            return None
        return None
