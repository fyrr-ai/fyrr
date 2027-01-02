"""Publish one frozen source at a time. Only the trusted adapter holds the code reader."""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from uuid import uuid4

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchOutput, SearchOutput, WriteRequest, WriteRow


class Unavailable(Exception):
    """No answer, including metadata, is safe to return."""


@dataclass(frozen=True)
class File:
    blob_sha: str
    sections: tuple[str, ...]

    def row(self, key: str) -> WriteRow:
        return {
            "id": key,
            "blob_sha": self.blob_sha,
            "readers": ["usr:admin"],
            "sections": [
                {"text": text, "location": {"kind": "code", "index": i}}
                for i, text in enumerate(self.sections)
            ],
        }


@dataclass(frozen=True)
class Generation:
    namespace: str
    event: int
    revision: str | None
    grant: int


@dataclass
class _Journal:
    event: int = -1
    checkpoint: int = -1
    stage: str | None = "scan"
    pending: WriteRequest | None = None


@dataclass
class _Content(_Journal):
    namespace: str = field(default_factory=lambda: "code-" + uuid4().hex)
    revision: str | None = None
    target: str | None = None
    blobs: dict[str, str] = field(default_factory=dict)


@dataclass
class _Access(_Journal):
    stage: str | None = "access"
    pending_event: int = -1
    minimum: int = 0
    readers: list[str] = field(default_factory=list)


class Source:
    """One private directory per (tenant, repository, ref, worktree)."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(mode=0o700, exist_ok=True)
        if directory.stat().st_mode & 0o077:
            raise PermissionError("source directory must be private")
        self.directory = directory

    @contextmanager
    def _lock(self, lane: str) -> Iterator[None]:
        with (self.directory / (lane + ".lock")).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    def _save(self, state: _Journal) -> None:
        path = self.directory / type(state).__name__
        temp = path.with_suffix(".tmp")
        with temp.open("w") as out:
            json.dump(asdict(state), out, separators=(",", ":"))
            out.flush()
            os.fsync(out.fileno())
        temp.replace(path)
        fd = os.open(self.directory, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _content(self) -> _Content:
        return _Content(**json.loads((self.directory / "_Content").read_bytes()))

    def _access(self) -> _Access:
        path = self.directory / "_Access"
        return _Access(**json.loads(path.read_bytes())) if path.exists() else _Access()

    def initialize(self, writer: Client) -> None:
        with self._lock("content"):
            if (self.directory / "_Content").exists():
                state = self._content()
            else:
                state = _Content(stage="initialize")
                self._save(state)
            if state.stage == "initialize":
                # A writer can only issue keys after a first publication. No caller
                # can read the marker until a separate, acknowledged grant.
                writer.write(
                    state.namespace,
                    {
                        "settings": {
                            "write_api": {"open": False},
                            "attributes": {"blob_sha": "string"},
                        },
                        "upserts": [{"id": "access", "text": "access", "readers": []}],
                    },
                )
                state.stage = "scan"
                self._save(state)

    def _commit(
        self, writer: Client, namespace: str, state: _Journal, request: WriteRequest | None = None
    ) -> None:
        if request is not None:
            request["idempotency_key"] = writer.issue_write_key(namespace)["idempotency_key"]
            state.pending = request
            self._save(state)
        if state.pending is None:
            return
        try:
            receipt = writer.write(namespace, state.pending)
        except FyrrError as error:
            if error.status in (400, 413):
                state.pending = None
                self._save(state)
            raise
        if receipt.get("skipped"):
            raise Unavailable
        if isinstance(state, _Access):
            state.checkpoint = state.pending_event
            if state.event == state.checkpoint:
                state.stage = None
        if isinstance(state, _Content):
            for row in state.pending.get("upserts", []):
                state.blobs[row["id"]] = row["blob_sha"]
            for key in state.pending.get("deletes", []):
                state.blobs.pop(key, None)
        state.pending = None
        self._save(state)

    def access(self, writer: Client, event: int, readers: list[str], *, minimum: int) -> None:
        """An independent grant stream. A grant requires at least the approved tree event."""
        with self._lock("access"):
            state = self._access()
            tree = self._content()
            if tree.stage == "initialize":
                raise Unavailable
            namespace = tree.namespace
            if event <= state.event:
                if (event, readers, minimum) != (state.event, state.readers, state.minimum):
                    raise ValueError("stale grant")
                if state.stage is None:
                    return
            state.event, state.stage = event, "access"
            state.readers, state.minimum = readers, minimum
            self._save(state)
            # Settle an earlier patch without reopening the gate on its old grant.
            self._commit(writer, namespace, state)
            if state.stage:
                state.pending_event = event
                self._commit(
                    writer, namespace, state, {"patches": [{"id": "access", "readers": readers}]}
                )

    def publish(
        self,
        writer: Client,
        event: int,
        revision: str | None,
        expected: dict[str, str] | None,
        files: dict[str, File],
        *,
        limit: int = 1000,
    ) -> None:
        """Compare a complete tree listing with its rendered files before inferring deletes."""
        with self._lock("content"):
            state = self._content()
            if state.stage == "initialize":
                raise Unavailable
            if event < state.event or (event == state.event and revision != state.target):
                raise ValueError("stale tree")
            if not 1 <= limit <= 50000 or event < 0 or (revision is None and expected):
                raise ValueError("invalid tree")
            blobs = {"file:" + path: file.blob_sha for path, file in files.items()}
            complete = expected == {path: file.blob_sha for path, file in files.items()}
            if event == state.checkpoint:
                if not complete or blobs != state.blobs:
                    raise ValueError("conflicting tree")
                return
            state.event, state.target, state.stage = event, revision, "scan"
            self._save(state)
            if not complete:
                raise ValueError("partial scan")
            state.stage = "write"
            self._save(state)
            # Finish any ambiguous request before diffing, even on a force push.
            self._commit(writer, state.namespace, state)
            changes = sorted(state.blobs.keys() - blobs.keys())
            changes.extend(key for key, sha in blobs.items() if state.blobs.get(key) != sha)
            for start in range(0, len(changes), limit):
                batch = changes[start : start + limit]
                self._commit(
                    writer,
                    state.namespace,
                    state,
                    {
                        "deletes": [key for key in batch if key not in blobs],
                        "upserts": [
                            files[key.removeprefix("file:")].row(key)
                            for key in batch
                            if key in blobs
                        ],
                    },
                )
            state.checkpoint, state.revision, state.stage = event, revision, None
            self._save(state)

    def status(self) -> tuple[Generation, str | None]:
        """Operator only. Report the last completed revision even during recovery."""
        tree, grant = self._content(), self._access()
        version = Generation(tree.namespace, tree.checkpoint, tree.revision, grant.checkpoint)
        stage = tree.stage or grant.stage
        if not stage and tree.checkpoint < grant.minimum:
            stage = "scan"
        return version, stage

    @contextmanager
    def _guard(self, user: Client, version: Generation) -> Iterator[None]:
        if version.revision is None or self.status() != (version, None):
            raise Unavailable
        if not user.fetch(
            version.namespace, {"source_id": "_api", "root_id": "access", "consistency": "strong"}
        )["documents"]:
            raise Unavailable
        yield
        if self.status() != (version, None):
            raise Unavailable

    def search(self, user: Client, code: Client, version: Generation, query: str) -> SearchOutput:
        with self._guard(user, version):
            return code.query(
                version.namespace,
                {
                    "query": query,
                    "retrieval": "lexical",
                    "consistency": "strong",
                    "fields": {"snippet": True, "include": ["blob_sha"]},
                },
            )

    def fetch(self, user: Client, code: Client, version: Generation, path: str) -> FetchOutput:
        with self._guard(user, version):
            return code.fetch(
                version.namespace,
                {"source_id": "_api", "root_id": "file:" + path, "consistency": "strong"},
            )

    def fetch_pages(
        self, user: Client, code: Client, version: Generation, path: str, *, max_pages: int
    ) -> Iterator[str]:
        """Yield one guarded page of source text on demand, without exposing the cursor."""
        cursor = None
        for _ in range(max_pages):
            if cursor is None:
                page = self.fetch(user, code, version, path)
            else:
                with self._guard(user, version):
                    page = code.fetch(
                        version.namespace, {"cursor": cursor, "consistency": "strong"}
                    )
            cursor = page["next_cursor"]
            meta = page["metadata"]
            docs = page["documents"]
            if (
                page["document_changed"]
                or meta["stale_version"]
                or meta["degraded"]
                or (meta["omitted_bytes"] and cursor is None)
                or len(docs) != 1
                or docs[0]["source_id"] != "_api"
                or docs[0]["root_id"] != "file:" + path
            ):
                raise Unavailable
            yield "".join(record["text"] for record in docs[0]["records"])
            if cursor is None:
                return
        raise Unavailable
