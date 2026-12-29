"""Read a bounded path history with the caller's fyrr client."""

import json
import re
from collections.abc import Mapping
from typing import Any

import httpx

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchedDocument, ResponseMetadata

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
    doc: FetchedDocument, path: str, default: str, releases: set[str], phrase: str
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
        data = json.loads(text)
        if not isinstance(data, dict):
            raise ValueError("invalid snapshot")
        if _field(data["path"]) != path:
            return None
        text = _field(data["text"], 32768)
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
            ("reverts", rf"^This reverts commit ({SHA})\.$"),
            ("cherry_pick_of", rf"^\(cherry picked from commit ({SHA})\)$"),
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
    publication = None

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
                        event = _event(doc, current, default, releases, proposal)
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
