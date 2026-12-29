"""One trusted runner, one reader identity and one task run."""

import json
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from hashlib import sha256
from time import time
from typing import Any

from refs.factory_refs import UNAVAILABLE, Location

from fyrr_client import Client
from fyrr_client.models import Filter, SearchHit

from .integrations import Selection

READ_ERRORS = (*UNAVAILABLE, sqlite3.Error, KeyError, ValueError, TypeError, RuntimeError)
FIELDS = ["kind", "rev_group", "expires_at", "topic", "stance", "approved"]
STAGES = {
    "startup",
    "first_failure",
    "relevant_change",
    "compaction",
    "handoff",
    "review",
    "manual",
}


@dataclass(frozen=True)
class Request:
    task: str
    repo: str | None = None
    ref: str | None = None
    revision: str | None = None
    change: str | None = None
    error: str | None = None
    role: str | None = None
    stage: str = "startup"
    question: str | None = None


@dataclass(frozen=True)
class Scope:
    groups: frozenset[str]
    # Enabled local selectors return published root IDs. None means unavailable.
    sources: dict[str, tuple[str, ...] | None]


def _encode(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


@dataclass
class Run:
    client: Client
    namespace: str
    assignment: Callable[[Request], Scope | None]
    live: Callable[[Client, Request, SearchHit], bool | None]
    proactive: bool = True
    select: Callable[[Selection, Request], None] | None = None
    _seen: dict[str, bytes] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        if self.client._max_retries:
            raise ValueError("use a dedicated Client with max_retries=0")

    def read(
        self, request: Request, budget_bytes: int, *, evidence_ref: str | None = None
    ) -> bytes:
        if type(budget_bytes) is not int or budget_bytes < 128:
            raise ValueError("reserve at least 128 bytes for status and gaps")
        if request.stage not in STAGES:
            raise ValueError("unknown stage")
        manual = request.stage == "manual" or bool(request.question) or evidence_ref is not None
        if not request.task.strip() or not (manual or self.proactive):
            return b'{"status":"empty","items":[]}'
        try:
            scope = self.assignment(request)
            if not scope or not scope.groups:
                return b'{"status":"unavailable","items":[]}'
            selection = Selection(self.client, self.namespace, manual)
            if self.select:
                try:
                    self.select(selection, request)
                except READ_ERRORS:
                    return b'{"status":"unavailable","items":[],"gaps":["sources"]}'
            gaps = selection.gaps
            gaps.extend(name for name, ids in scope.sources.items() if ids is None)
            roots = list(
                dict.fromkeys(root for ids in scope.sources.values() if ids for root in ids)
            )
            roots.extend(root for root in selection.pins if root not in roots)
            if evidence_ref is not None:
                # Narrow only. Compare the entire canonical reference after the strong read.
                selected = Location.decode(evidence_ref).root
                roots = [selected] if selected in roots else []
            if not roots:
                return self._pack({}, gaps, budget_bytes, manual)
            if len(roots) > 32:
                raise ValueError("too many selected records")
            filters: list[Filter] = [
                {"field": "task_key", "op": "eq", "value": request.task},
                {"field": "rev_group", "op": "in", "value": [*sorted(scope.groups)]},
                {"field": "root_id", "op": "in", "value": [*roots]},
            ]
            page = self.client.query(
                self.namespace,
                {
                    "sources": ["_api"],
                    "projects": [request.repo] if request.repo else None,
                    "filter": {"and": filters},
                    "order": "updated_at",
                    "output": "content",
                    "fields": {"include": FIELDS},
                    "consistency": "strong",
                    "limit": 32,
                },
            )
            meta = page["metadata"]
            if meta["stale_version"]:
                return b'{"status":"stale","items":[]}'
            if page.get("truncated") or meta["omitted_bytes"] or meta["degraded"]:
                gaps.append("reader")
            hits = {hit["root_id"]: hit for hit in page["hits"]}
            items: dict[str, dict[str, Any]] = {}
            for root in roots:
                hit = hits.get(root)
                if hit is None or hit["content"] is None:
                    if root in selection.pins:
                        gaps.append("stale")
                    continue
                location = Location(
                    self.namespace, hit["source_id"], root, hit["record_id"], hit["revision"], 0
                )
                pin = selection.pins.get(root)
                if pin is not None and pin != (
                    location if isinstance(pin, Location) else hit["content"]
                ):
                    gaps.append("stale")
                    continue
                token = location.encode()
                if evidence_ref is not None and token != evidence_ref:
                    continue
                attrs = {name: hit["attributes"][name] for name in FIELDS}
                if attrs["rev_group"] not in scope.groups:
                    continue
                if attrs["kind"] == "lesson" and attrs.get("approved") is not True:
                    if root in selection.pins:
                        gaps.append("stale")
                    continue
                try:
                    allowed = self.live(self.client, request, hit)
                except Exception:
                    allowed = None
                if allowed is None:
                    gaps.append("unavailable")
                if allowed is not True:
                    continue
                items[token] = dict(attrs, root_id=root, evidence_ref=token, text=hit["content"])
            if self.assignment(request) != scope:
                return b'{"status":"unavailable","items":[]}'
            now = time()
            current = {key: item for key, item in items.items() if now < item["expires_at"]}
            if len(current) < len(items):
                if not current and not gaps:
                    return b'{"status":"stale","items":[]}'
                gaps.append("stale")
            return self._pack(current, gaps, budget_bytes, manual)
        except READ_ERRORS:
            return b'{"status":"unavailable","items":[]}'

    def _pack(
        self, items: dict[str, dict[str, Any]], gaps: list[str], limit: int, manual: bool
    ) -> bytes:
        claims: dict[str, dict[str, str]] = {}
        for key, item in items.items():
            if item.get("topic") and item.get("stance"):
                claims.setdefault(item["topic"], {})[key] = item["stance"]
        conflicts = {k: v for k, v in claims.items() if len(set(v.values())) > 1}
        pending = []
        for item in items.values():
            item.pop("expires_at")
            item.pop("approved", None)
            version = sha256(
                _encode([item, sorted(conflicts.get(item.get("topic", ""), {}).items())])
            ).digest()
            if manual or self._seen.get(item["root_id"]) != version:
                pending.append((item, version))
        pending.sort(
            key=lambda row: (row[0]["kind"] != "code", row[0].get("topic") not in conflicts)
        )
        output: list[dict[str, Any]] = []
        reply: dict[str, Any] = dict(
            status="partial",
            items=output,
            gaps=sorted(set(gaps)),
            disagreements=list(conflicts),
            more=True,
        )
        # Reserve space for code before packing labels and keep named gaps when they fit.
        omitted = bool(conflicts) and len(_encode(reply)) > limit // 4
        if omitted:
            reply["disagreements"] = ["omitted"]
        if len(_encode(reply)) > limit:
            omitted = True
            reply["gaps"] = ["sources"]
        for item, version in pending:
            output.append(item)
            clipped = len(_encode(reply)) > limit
            if clipped:
                text = item["text"]
                lo, hi = 0, len(text)
                while lo < hi:
                    mid = (lo + hi + 1) // 2
                    item["text"] = text[:mid]
                    if len(_encode(reply)) <= limit:
                        lo = mid
                    else:
                        hi = mid - 1
                if not lo:
                    output.pop()
                    break
                item["text"] = text[:lo]
            if not manual:
                self._seen[item["root_id"]] = version
            if clipped:
                break
        else:
            if omitted:
                return _encode(reply)
            del reply["more"]
            if not gaps:
                reply["status"] = "ok" if output else "empty"
            elif not items:
                reply["status"] = "unavailable"
        return _encode(reply)
