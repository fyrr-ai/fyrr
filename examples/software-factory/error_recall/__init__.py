"""One advisory lookup per confirmed failure in a serial factory run."""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Literal, TypedDict

import httpx
from recovery.check_event import Job, latest

from fyrr_client import Client, FyrrError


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

    def __init__(self, store: Path, principal: str, reader_url: str, namespace: str) -> None:
        self.store = store
        self.principal = principal
        self.reader_url = reader_url
        self.namespace = namespace
        self.counts = Counters()
        self._seen: set[tuple[str, str, str, str, int]] = set()
        self._delivered: bool | None = None

    def lookup(
        self,
        job: Job,
        error_category: str,
        *,
        api_key: str,
        approved: Mapping[str, str],
        path: str | None = None,
        symbol: str | None = None,
    ) -> list[Hint]:
        """Use only the scheduler's current job and independent source approvals."""
        try:
            event = latest(
                self.store,
                principal=self.principal,
                tenant=job["tenant"],
                task=job["task"],
                run=job["run"],
                attempt=job["attempt"],
            )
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
            hints = self._fetch(api_key, root, approved, event["revision"])
        except (
            FyrrError,
            httpx.HTTPError,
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

    def _fetch(
        self, api_key: str, root: str, approved: Mapping[str, str], revision: str
    ) -> list[Hint]:
        with Client(self.reader_url, api_key=api_key, timeout=2, max_retries=0) as reader:
            page = reader.fetch(
                self.namespace,
                {
                    "source_id": "_api",
                    "root_id": root,
                    "consistency": "strong",
                    "deadline_ms": 1000,
                },
            )
        if page["document_changed"] is not False or page["next_cursor"] is not None:
            return []
        (doc,) = page["documents"]
        (record,) = doc["records"]
        if (
            doc["source_id"] != "_api"
            or doc["root_id"] != root
            or not record["revision"]
            or record["revision"] != approved[root]
            or len(record["text"]) > 2048
        ):
            return []
        data = json.loads(record["text"])
        if (
            not isinstance(data, dict)
            or data.keys() != {"revision", "fix", "applies_when", "next_check"}
            or data["revision"] != revision
            or not all(isinstance(v, str) and v.strip() for v in data.values())
        ):
            return []
        return [
            Hint(
                source_id="_api",
                root_id=root,
                revision=record["revision"],
                fix=data["fix"],
                applies_when=data["applies_when"],
                next_check=data["next_check"],
                advisory_only=True,
            )
        ]

    def outcome(self, *, changed_action: bool, verified_fix: bool) -> None:
        """Report the latest eligible failure once, after independent verification."""
        if self._delivered is not None:
            self.counts.hints_changed_action += int(self._delivered and changed_action)
            self.counts.verified_fixes += int(verified_fix)
            self.counts.unresolved -= int(verified_fix)
            self._delivered = None
