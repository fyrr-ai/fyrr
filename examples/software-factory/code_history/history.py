"""Read bounded path or symbol history with the caller's fyrr client."""

import json
import re
from collections.abc import Mapping
from dataclasses import asdict
from typing import Any, Unpack

import httpx
from code_symbols.lookup import lookup
from decisions.reviewed import Decisions, Scope
from refs.factory_refs import Location

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchedDocument, QueryRequest, ResponseMetadata, SearchOutput

TYPES = {
    "commits": ["github-commit", "git-change"],
    "code": ["github-file"],
    "pull_requests": ["github-pr", "review"],
    "issues": ["github-issue"],
    "checks": ["check"],
    "incidents": ["incident"],
}
SHA = r"[0-9a-f]{40}(?:[0-9a-f]{24})?"
Event = dict[str, Any]


def _field(value: object, limit: int = 1024) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > limit:
        raise ValueError("invalid history field")
    return value


def _event(
    namespace: str, doc: FetchedDocument, path: str, default: str, releases: set[str], phrase: str
) -> Event | None:
    kind = doc["source_type"]
    record = doc["records"][0]
    text = record["text"]
    info = doc["connector_map"] or {}
    branch, commit, previous = None, None, None
    status = doc["status"]
    date = doc["created_at"]
    if kind == "github-commit":
        # The writer splits the single commit section without removing separators.
        text = "".join(r["text"] for r in doc["records"])
        commit, short, text = text.split("\n", 2)
        if short != commit[:12] or path not in text.splitlines():
            return None
        branch = _field(info["branch"]) if "branch" in info else None
    elif kind == "github-file":
        if info.get("path") != path:
            return None
        branch, commit = _field(info["branch"]), _field(info["commit_sha"])
        date = doc["updated_at"]
    elif kind in ("github-pr", "github-issue"):
        mention = re.compile(r"(?<![\w./-])" + re.escape(path) + r"(?![\w/-]|\.\w)")
        matches = [r for r in doc["records"] if mention.search(r["text"])]
        if not matches:
            return None
        record = matches[-1]
        text = record["text"]
    else:
        if len(doc["records"]) != 1:
            raise ValueError("split snapshot")
        data = json.loads(_field(text, 16_384))
        if not isinstance(data, dict):
            raise ValueError("invalid snapshot")
        if _field(data["path"]) != path:
            return None
        text = _field(data["text"], 16_384)
        branch = _field(data["branch"])
        commit = _field(data["commit"])
        status = _field(data["status"], 64)
        date = doc["updated_at"]
        if kind == "git-change" and "previous_path" in data:
            previous = _field(data["previous_path"])
    if commit is not None and not re.fullmatch(SHA, commit):
        raise ValueError("commit")
    applicability = "unknown"
    if kind in ("review", "github-pr") and status in ("open", "closed"):
        applicability = "unmerged"
    elif branch == default:
        applicability = "default"
    elif branch in releases:
        applicability = "release"
    duplicate = False
    start = 0
    if phrase.strip() and kind in ("github-pr", "review", "github-issue"):
        proposal = re.compile(re.escape(phrase), re.IGNORECASE)
        if match := proposal.search(text):
            duplicate = True
            start = max(0, match.start() - 128)
        elif kind != "review":
            duplicate = any(proposal.search(r["text"]) for r in doc["records"] if r is not record)
    result: Event = dict(
        source_id=doc["source_id"],
        source_type=kind,
        root_id=doc["root_id"],
        record_id=record["record_id"],
        evidence_ref=Location(
            namespace,
            doc["source_id"],
            doc["root_id"],
            record["record_id"],
            record["revision"],
            start if kind in ("github-pr", "github-issue") else 0,
        ).encode(),
        uri=record.get("record_uri") or doc["source_uri"],
        path=path,
        previous_path=previous,
        commit=commit,
        branch=branch,
        status=status,
        applicability=applicability,
        date=date,
        text=text[start : start + 512],
        possible_duplicate=duplicate,
    )
    if kind in TYPES["commits"]:
        for key, pattern in (
            ("reverts", rf"^This reverts commit ({SHA})\.\r?$"),
            ("cherry_pick_of", rf"^\(cherry picked from commit ({SHA})\)\r?$"),
        ):
            if match := re.search(pattern, text, re.MULTILINE):
                result[key] = match[1]
    return result


def trace(
    reader: Client,
    namespace: str,
    project: str,
    path: str,
    *,
    settings: Mapping[str, object],
    default: str,
    releases: set[str],
    proposal: str = "",
    expected_publication: str | None = None,
) -> dict[str, Any]:
    """Use only the configured index, with no fallback credentials or live lookups."""
    _field(path)
    depth = settings.get("history_depth")
    enabled = {k for k in TYPES if k != "commits" and settings.get(k) is True}
    if type(depth) is int and 1 <= depth <= 100:
        enabled.add("commits")
    gaps = set(TYPES) - enabled
    paths = [path]  # Extend only with explicit, visible rename edges.
    events: dict[tuple[str, str], Event] = {}
    seen: set[str] = set()
    publication = expected_publication

    def verify(meta: ResponseMetadata, group: str) -> None:
        nonlocal publication
        publication = publication or meta["publication_id"]
        if meta["publication_id"] != publication or meta["stale_version"]:
            raise ValueError("publication changed")
        if meta["degraded"]:
            gaps.add(group)

    def documents(current: str, group: str) -> list[FetchedDocument]:
        page = reader.query(
            namespace,
            {
                "query": current,
                "projects": [project],
                "source_types": TYPES[group],
                "retrieval": "lexical",
                "query_match": "all",
                "rerank": {"enabled": False},
                "consistency": "strong",
                "output": "metadata",
                "limit": 5,
            },
        )
        verify(page["metadata"], group)
        hits = page["hits"]
        if page.get("truncated") or len(hits) == 5:
            gaps.add(group)
        if not hits:
            return []
        fetched = reader.fetch(
            namespace,
            {
                "consistency": "strong",
                "documents": [{"source_id": h["source_id"], "root_id": h["root_id"]} for h in hits],
            },
        )
        verify(fetched["metadata"], group)
        if fetched["next_cursor"] or len(fetched["documents"]) != len(hits):
            gaps.add(group)
        return fetched["documents"]

    try:
        for current in paths:
            for group in TYPES:
                if group not in enabled:
                    continue
                for doc in documents(current, group):
                    try:
                        event = _event(namespace, doc, current, default, releases, proposal)
                    except (ValueError, KeyError, TypeError, IndexError, RecursionError):
                        gaps.add(group)
                        continue
                    if (doc["connector_map"] or {}).get("paths_truncated"):
                        gaps.add(group)
                    if not event:
                        continue
                    seen.add(group)
                    events.setdefault((doc["source_id"], doc["root_id"]), event)
                    old = event["previous_path"]
                    if old and old not in paths:
                        if len(paths) < 3:
                            paths.append(old)
                        else:
                            gaps.add(group)
    except (FyrrError, httpx.HTTPError, ValueError):
        if expected_publication is not None:
            raise
        events.clear()
        gaps.update(enabled)
    gaps.update(enabled - seen)
    ordered = sorted(
        events.values(), key=lambda e: (e["date"] or "~", e["source_id"], e["root_id"])
    )
    if len(ordered) > 20:
        gaps.add("timeline")
    timeline = ordered[:20]
    failures = {
        (e["branch"], e["commit"])
        for e in timeline
        if e["source_type"] == "check" and e["status"] == "failed"
    }
    for e in timeline:
        e["candidate_first_bad"] = (
            e["source_type"] in TYPES["commits"] and (e["branch"], e["commit"]) in failures
        )
    return {
        "timeline": timeline,
        "unavailable_sources": sorted(set(TYPES) - enabled),
        "history_gaps": sorted(gaps),
        "uncertainty": "Cause unknown. History is incomplete."
        if gaps
        else "Cause unknown. A failing check at a revision does not prove a regression.",
    }


def trace_symbol(
    book: Decisions,
    worker: str,
    project: str,
    name: str,
    *,
    pin: Any,
    topic: str,
    settings: Mapping[str, object],
    releases: set[str],
    proposal: str = "",
) -> dict[str, Any]:
    """Resolve one indexed definition and recheck advice in the trusted owner process."""
    reader = book.readers.get(worker)
    unavailable = {"state": "unavailable", "timeline": []}
    if reader is None or settings.get("code") is not True:
        return unavailable

    def query(**request: Unpack[QueryRequest]) -> SearchOutput:
        page = reader.query(book.namespace, request)
        if page.get("truncated"):
            raise ValueError("incomplete symbol list")
        return page

    try:
        page = lookup(  # type: ignore[no-untyped-call]
            query, pin, sections=True, repo=project, name=_field(name)
        )
        if page["state"] != "ok":
            return {"state": page["state"], "timeline": []}
        (definition,) = page["items"]
        branch = book.default_branch
        if definition["ref"] != "refs/heads/" + branch:
            return unavailable
        path = definition["path"]
        scope = Scope(branch, definition["revision"], [path], [name], [])
        advice = (
            book.lookup(topic, worker, scope) if settings.get("pull_requests") is True else None
        )
        result = trace(
            reader,
            book.namespace,
            project,
            path,
            settings=settings,
            default=branch,
            releases=releases,
            proposal=proposal,
            expected_publication=pin.publication,
        )
    except (FyrrError, httpx.HTTPError, ValueError, KeyError, TypeError):
        return unavailable
    reviews = {
        (e["source_id"], e["root_id"])
        for e in result["timeline"]
        if e["source_type"] in TYPES["pull_requests"]
    }
    decision = None
    if advice and any(
        (ref["source_id"], ref["root_id"]) in reviews for ref in advice.review.evidence_refs
    ):
        decision = asdict(advice)
    return dict(result, state="ok", definition=definition, decision=decision)
