"""One trusted runner's in-memory handoff for a single task lookup."""

from __future__ import annotations

import json
from base64 import urlsafe_b64decode, urlsafe_b64encode
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from time import time
from typing import NamedTuple
from weakref import WeakKeyDictionary

import httpx

from fyrr_client import Client, FyrrError
from fyrr_client.models import DocumentKey, FetchDocument


@dataclass(frozen=True)
class Scope:
    tenant: str
    repo: str
    task: str
    input_version: str
    valid_from: float
    expires: float


class EvidenceRef(NamedTuple):
    source: str
    root: str
    record: str
    revision: str
    start: int
    end: int

    def encode(self) -> str:
        return urlsafe_b64encode(json.dumps(self).encode()).decode()

    @classmethod
    def decode(cls, token: str) -> EvidenceRef:
        # Only the runner's own in-memory tokens cross this boundary.
        return cls(*json.loads(urlsafe_b64decode(token)))

    def document(self) -> FetchDocument:
        return {
            "source_id": self.source,
            "root_id": self.root,
            "window": {
                "record_id": self.record,
                "revision": self.revision,
                "start": self.start,
                "end": self.end,
            },
        }


class Batch(NamedTuple):
    publication: str
    tokens: tuple[str, ...]


LiveCheck = Callable[[Client, str, tuple[EvidenceRef, ...]], set[EvidenceRef] | None]
Passages = dict[EvidenceRef, str]
UNAVAILABLE = (OSError, httpx.HTTPError, FyrrError)


class Handoff:
    def __init__(
        self,
        scope: Scope,
        limits: dict[str, int],
        *,
        assignment: Callable[[Client], Scope | None],
        live: LiveCheck | None,
    ) -> None:
        if not limits or min(limits.values()) < 1 or sum(limits.values()) > 5:
            raise ValueError("allocate one to five references across namespaces")
        self._scope = scope
        self._limits = limits.copy()
        self._assignment = assignment
        self._live = live
        self._saved: dict[str, Batch] = {}
        self._refreshed: WeakKeyDictionary[Client, dict[str, Batch]] = WeakKeyDictionary()
        self.counts: Counter[str] = Counter()

    def _assigned(self, worker: Client) -> bool:
        try:
            return (
                self._assignment(worker) == self._scope
                and self._scope.valid_from <= time() < self._scope.expires
            )
        except UNAVAILABLE:
            return False

    def read(self, worker: Client) -> tuple[str, ...]:
        """Only literal evidence crosses into any worker, including a blind reviewer."""
        passages = []
        for namespace, limit in self._limits.items():
            if not self._assigned(worker):
                self.counts["rejection"] += 1
                return ()
            try:
                passages.extend(self._resolve(worker, namespace, limit))
            except UNAVAILABLE:
                self.counts["rejection"] += 1
        if not self._assigned(worker):
            self.counts["rejection"] += 1
            return ()
        return tuple(passages)

    def _resolve(self, worker: Client, namespace: str, limit: int) -> list[str]:
        # A narrower refresh must never replace another worker's selection.
        saved = self._refreshed.get(worker, {}).get(namespace) or self._saved.get(namespace)
        denied: list[DocumentKey] = []
        if saved:
            self.counts["revalidation"] += 1
            try:
                current = self._fetch(worker, namespace, saved)
            except UNAVAILABLE:
                current = {}
            allowed = self._allowed(worker, namespace, current)
            denied = [
                {"source_id": ref.source, "root_id": ref.root}
                for ref in current
                if ref not in allowed
            ]
            if current and not denied:
                self.counts["reuse"] += 1
                return list(current.values())
            self.counts["rejection"] += 1
            self.counts["fallback"] += 1
            if not self._assigned(worker):
                return []

        self.counts["refresh" if saved else "original_search"] += 1
        result = worker.query(
            namespace,
            {
                "exclude": denied or None,
                "projects": [self._scope.repo],
                "filter": {
                    "and": [
                        {"field": "task_key", "op": "eq", "value": self._scope.task},
                        {"field": "active", "op": "eq", "value": True},
                    ]
                },
                "order": "updated_at",
                "limit": limit,
                "excerpt_chars": 320,
                "consistency": "strong",
            },
        )
        meta = result["metadata"]
        if meta["stale_version"] or meta["degraded"] or result.get("truncated"):
            self.counts["rejection"] += 1
            return []
        found: Passages = {}
        for hit in result["hits"]:
            excerpt = hit["excerpt"]
            if excerpt:
                ref = EvidenceRef(
                    hit["source_id"],
                    hit["root_id"],
                    hit["record_id"],
                    hit["revision"],
                    excerpt["start"],
                    excerpt["end"],
                )
                found[ref] = excerpt["text"]
        allowed = self._allowed(worker, namespace, found)
        if allowed != found:
            self.counts["rejection"] += 1
        if allowed:
            batches = self._refreshed.setdefault(worker, {}) if saved else self._saved
            batches[namespace] = Batch(meta["publication_id"], tuple(r.encode() for r in allowed))
        return list(allowed.values())

    def _allowed(self, worker: Client, namespace: str, found: Passages) -> Passages:
        if not found or self._live is None:
            return found
        granted = self._live(worker, namespace, tuple(found))
        if granted is None:
            raise OSError("live grants unavailable")
        return {ref: text for ref, text in found.items() if ref in granted}

    @staticmethod
    def _fetch(worker: Client, namespace: str, saved: Batch) -> Passages:
        refs = tuple(EvidenceRef.decode(token) for token in saved.tokens)
        page = worker.fetch(
            namespace, {"documents": [r.document() for r in refs], "consistency": "strong"}
        )
        meta = page["metadata"]
        if (
            page["document_changed"]
            or page["next_cursor"]
            or meta["stale_version"]
            or meta["publication_id"] != saved.publication
        ):
            return {}
        found = {
            EvidenceRef(
                doc["source_id"],
                doc["root_id"],
                row["record_id"],
                row["revision"],
                window["start"],
                window["end"],
            ): row["text"]
            for doc in page["documents"]
            if (window := doc.get("window"))
            for row in doc["records"]
        }
        return found if tuple(found) == refs else {}
