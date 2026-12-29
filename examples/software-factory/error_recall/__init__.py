"""One advisory lookup per confirmed failure in a serial factory run."""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from functools import partial
from hashlib import sha256
from pathlib import Path
from typing import Literal, TypedDict

import httpx
from recovery.check_event import Job, latest
from refs.factory_refs import UNAVAILABLE, Batch, EvidenceRef, LiveCheck

from fyrr_client import Client


@dataclass(slots=True)
class Counters:
    eligible_failures: int = 0
    lookups: int = 0
    hints_delivered: int = 0
    hints_changed_action: int = 0
    verified_fixes: int = 0
    no_hit: int = 0
    unresolved: int = 0


class Hint(TypedDict):
    source_id: str
    root_id: str
    revision: str
    evidence_ref: str
    fix: str
    applies_when: str
    next_check: str
    advisory_only: Literal[True]


def scope_id(
    repo: str,
    check_id: str,
    error_category: str,
    *,
    path: str | None = None,
    symbol: str | None = None,
) -> str:
    """Stable document key shared with the trusted publisher."""
    if error_category not in ("capacity", "timeout", "assertion"):
        raise ValueError("unknown error category")
    if path is not None and not re.fullmatch(r"[\w.][\w./ -]{0,255}", path):
        raise ValueError("invalid path")
    if symbol is not None and not re.fullmatch(r"\w[\w.:]{0,127}", symbol):
        raise ValueError("invalid symbol")
    scope = [repo, check_id, error_category, path, symbol]
    return sha256(json.dumps(scope, separators=(",", ":")).encode()).hexdigest()


class Recall:
    """Keep one instance per authenticated run. Never cache a reader answer."""

    def __init__(
        self,
        store: Path,
        principal: str,
        reader_url: str,
        namespace: str,
        *,
        live: LiveCheck | None = None,
    ) -> None:
        self.store = store
        self.principal = principal
        self.reader_url = reader_url
        self.namespace = namespace
        self.live = live
        self.counts = Counters()
        self._seen: set[tuple[str, str, str, str, int]] = set()
        self._delivered: bool | None = None

    def lookup(
        self,
        job: Job,
        error_category: str,
        *,
        api_key: str,
        approved: Mapping[str, Batch],
        path: str | None = None,
        symbol: str | None = None,
    ) -> list[Hint]:
        """Use only the scheduler's current job and independent source approvals."""
        try:
            current = partial(
                latest,
                self.store,
                principal=self.principal,
                tenant=job["tenant"],
                task=job["task"],
                run=job["run"],
                attempt=job["attempt"],
            )
            event = current()
            if (
                not event
                or event["status"] != "failed"
                or event["last_verified_stage"] != "check_exited"
                or event["event_seq"] != job["event_seq"] + 1
                or event.get("patch_id") != job.get("patch_id")
                or any(event.get(k) != v for k, v in job.items() if k != "event_seq")
            ):
                return []
            repo, check = event["repo"], event["check_id"]
            root = scope_id(repo, check, error_category, path=path, symbol=symbol)
        except (OSError, KeyError, TypeError, ValueError, RecursionError):
            return []

        failure = (repo, check, error_category, event["revision"], event["attempt"])
        if failure in self._seen:
            return []
        self._seen.add(failure)
        self.counts.eligible_failures += 1
        self.counts.unresolved += 1
        self.counts.lookups += 1
        try:
            batch = approved[root]
            hints = self._fetch(api_key, root, batch, event["revision"])
            if hints and (current() != event or approved.get(root) != batch):
                hints = []
        except (
            *UNAVAILABLE,
            AttributeError,
            httpx.InvalidURL,
            KeyError,
            TypeError,
            ValueError,
            RecursionError,
        ):
            hints = []
        self._delivered = bool(hints)
        self.counts.hints_delivered += len(hints)
        self.counts.no_hit += int(not hints)
        return hints

    def _fetch(self, api_key: str, root: str, batch: Batch, revision: str) -> list[Hint]:
        if not 1 <= len(batch.tokens) <= 5:
            return []
        refs = batch.references(self.namespace)[:3]
        if len({r.root for r in refs}) != len(refs) or any(
            r.source != "_api"
            or not re.fullmatch(rf"{root}(?:\.[0-9]+)?", r.root)
            or r.start != 0
            or type(r.end) is not int
            or not 1 <= r.end <= 2048
            for r in refs
        ):
            return []
        with Client(self.reader_url, api_key=api_key, timeout=2, max_retries=0) as reader:
            page = reader.fetch(
                self.namespace,
                {
                    "documents": [r.document() for r in refs],
                    "consistency": "strong",
                    "deadline_ms": 1000,
                },
            )
            meta = page["metadata"]
            if (
                page["next_cursor"] is not None
                or meta["stale_version"] is not False
                or meta["degraded"] != []
            ):
                return []
            # A correction or withdrawal invalidates only its own pinned window.
            found: dict[EvidenceRef, str] = {}
            for doc in page["documents"]:
                if doc.get("document_changed") is not False or not (window := doc.get("window")):
                    continue
                (row,) = doc["records"]
                ref = EvidenceRef(
                    doc["source_id"],
                    doc["root_id"],
                    row["record_id"],
                    row["revision"],
                    window["start"],
                    window["end"],
                )
                if (
                    ref in refs
                    and window["record_id"] == ref.record
                    and len(row["text"]) == ref.end
                ):
                    found[ref] = row["text"]
            if found and self.live is not None:
                granted = self.live(reader, self.namespace, tuple(found))
                if granted is None:
                    return []
                found = {r: text for r, text in found.items() if r in granted}

        hints = []
        for ref, text in found.items():
            try:
                data = json.loads(text)
            except (ValueError, RecursionError):
                continue
            if (
                not isinstance(data, dict)
                or data.keys() != {"revision", "fix", "applies_when", "next_check"}
                or data["revision"] != revision
                or not all(isinstance(v, str) and v.strip() for v in data.values())
            ):
                continue
            hints.append(
                Hint(
                    source_id=ref.source,
                    root_id=ref.root,
                    revision=ref.revision,
                    evidence_ref=ref.location(self.namespace).encode(),
                    fix=data["fix"],
                    applies_when=data["applies_when"],
                    next_check=data["next_check"],
                    advisory_only=True,
                )
            )
        return hints

    def outcome(self, *, changed_action: bool, verified_fix: bool) -> None:
        """Report the latest eligible failure once, after independent verification."""
        if self._delivered is not None:
            self.counts.hints_changed_action += int(self._delivered and changed_action)
            self.counts.verified_fixes += int(verified_fix)
            self.counts.unresolved -= int(verified_fix)
            self._delivered = None
