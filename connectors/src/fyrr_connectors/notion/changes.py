"""Where a content sync stands, and which pages changed since.

The cursor is the only state: the watermark, the roots that were
walked, and the subtrees that still await a walk with the path the first of
them reached. It holds page IDs, root revision hashes and one timestamp, never principals.

Notion has no change feed. `search`, newest edit first, hints at what
changed. Explicit roots read down to the watermark less an overlap. Workspace
discovery reads all results because a new share may have an old edit time.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from ..validate import MAX_CURSOR_BYTES
from .client import Client, instant
from .config import ident

#: How far below the watermark search is read again: its index lags.
OVERLAP = timedelta(hours=1)
#: Notion stamps an edit to the minute; a read this soon after the stamp may
#: miss a later edit that carries the same stamp.
SETTLE = timedelta(minutes=2)
#: Subtrees one rendered page may queue; beyond it the page itself is walked.
MAX_WALKS = 64
#: Levels of a walk's path the cursor keeps; a deeper walk continues from
#: its ancestor at this depth.
PATH_LEVELS = 100
SEARCH = {
    "filter": {"property": "object", "value": "page"},
    "sort": {"direction": "descending", "timestamp": "last_edited_time"},
}


def later(stamp: object, than: str) -> str:
    """The later of two Notion timestamps; `than` when `stamp` is none."""
    one, other = instant(stamp), instant(than)
    if isinstance(stamp, str) and one is not None and (other is None or one > other):
        return stamp
    return than


def earlier(stamp: object, than: str | None) -> str | None:
    """The earlier valid timestamp; `than` when `stamp` is absent."""
    one, other = instant(stamp), instant(than)
    if isinstance(stamp, str) and one is not None and (other is None or one < other):
        return stamp
    return than


def settled(page: Mapping[str, Any], read_at: datetime) -> bool:
    """Whether no later edit can still carry the page's `last_edited_time`."""
    stamp = instant(page.get("last_edited_time"))
    return stamp is None or read_at - stamp >= SETTLE


def _pack(ids: list[str]) -> str:
    return base64.b64encode(bytes.fromhex("".join(ids).replace("-", ""))).decode()


def _unpack(value: str) -> list[str]:
    data = base64.b64decode(value, validate=True)
    return [str(UUID(bytes=data[i : i + 16])) for i in range(0, len(data), 16)]


@dataclass
class Cursor:
    #: The newest `last_edited_time` search had shown when the last pass
    #: began; empty when it showed nothing; None before the first pass.
    since: str | None = None
    #: The roots whose walk was queued; a root added later is walked then.
    roots: list[tuple[str, str]] = field(default_factory=list)
    exclude: str = ""
    #: `(kind, ID)` of the subtrees still to walk, and how far the first got.
    walks: list[tuple[str, str]] = field(default_factory=list)
    path: list[str] = field(default_factory=list)
    root_revisions: dict[str, str] = field(default_factory=dict)

    @classmethod
    def decode(cls, text: str | None) -> Cursor:
        if text is None:
            return cls()
        try:
            if len(text.encode()) > MAX_CURSOR_BYTES:
                raise ValueError
            state = json.loads(text)
            if not isinstance(state, dict) or state.get("v") not in (1, 2):
                raise ValueError
            databases: list[str] = []
            exclude = ""
            if state["v"] == 2:
                state["roots"] = _unpack(state["roots"])
                databases = _unpack(state.get("databases", ""))
                exclude = state.get("exclude", "")
                if not isinstance(exclude, str) or (
                    exclude
                    and (len(exclude) != 16 or any(c not in "0123456789abcdef" for c in exclude))
                ):
                    raise ValueError
                state["path"] = _unpack(state["path"])
                state["root_revisions"] = {}
            since = state["since"]
            if since is not None and (
                not isinstance(since, str) or (since and instant(since) is None)
            ):
                raise ValueError
            for key in ("roots", "walks", "path"):
                if not isinstance(state[key], list):
                    raise ValueError
            root_revisions = state["root_revisions"]
            if not isinstance(root_revisions, dict) or any(
                not isinstance(value, str)
                or len(value) != 32
                or any(char not in "0123456789abcdef" for char in value)
                for value in root_revisions.values()
            ):
                raise ValueError
            root_revisions = {ident(key): value for key, value in root_revisions.items()}
            roots = [("page", ident(root)) for root in state["roots"]]
            roots.extend(("database", node) for node in databases)
            walks = []
            for entry in state["walks"]:
                if state["v"] == 2 and type(entry) is int and 0 <= entry < len(roots):
                    walks.append(roots[entry])
                    continue
                if (
                    not isinstance(entry, list)
                    or len(entry) != 2
                    or entry[0] not in ("page", "database")
                ):
                    raise ValueError
                walks.append((entry[0], ident(entry[1])))
            if len(state["path"]) > PATH_LEVELS:
                raise ValueError
            return cls(
                since=since,
                roots=roots,
                exclude=exclude,
                walks=walks,
                path=[ident(node) for node in state["path"]],
                root_revisions=root_revisions,
            )
        except (ValueError, KeyError, TypeError):
            raise ValueError("notion_cursor_invalid") from None

    def encode(self) -> str:
        pages = [node for kind, node in self.roots if kind == "page"]
        databases = [node for kind, node in self.roots if kind == "database"]
        if not databases and not self.exclude:
            state = {
                "v": 1,
                "since": self.since,
                "roots": pages,
                "walks": self.walks,
                "path": self.path,
                "root_revisions": self.root_revisions,
            }
            text = json.dumps(state, separators=(",", ":"), sort_keys=True)
            if len(text) <= MAX_CURSOR_BYTES:
                return text
        # The revision cache only saves reads. Index queued walks in the
        # packed page IDs followed by the packed database IDs.
        indices = {node: i for i, node in enumerate(pages + databases)}
        compact = {
            "v": 2,
            "since": self.since,
            "roots": _pack(pages),
            "databases": _pack(databases),
            "exclude": self.exclude,
            "walks": [indices.get(node, (kind, node)) for kind, node in self.walks],
            "path": _pack(self.path),
        }
        text = json.dumps(compact, separators=(",", ":"), sort_keys=True)
        if len(text) > MAX_CURSOR_BYTES:
            # Never a truncated list: a dropped root would never be walked.
            raise ValueError("notion_cursor_too_large")
        return text


def changed(search: Iterable[list[dict[str, Any]]], since: str) -> Iterator[list[dict[str, Any]]]:
    """What search shows of the pages edited since `since` less the overlap,
    newest first, answer by answer. Reading stops after an answer that holds
    nothing that new."""
    watermark = instant(since)
    bound = None if watermark is None else watermark - OVERLAP
    for results in search:
        fresh = []
        for page in results:
            stamp = instant(page.get("last_edited_time"))
            if page.get("object") == "page" and (bound is None or stamp is None or stamp >= bound):
                fresh.append(page)
        if results and not fresh:
            return
        yield fresh


def newest(client: Client) -> str:
    """The newest `last_edited_time` search shows; empty when it shows nothing."""
    head = ""
    for page in next(client.pages("search", SEARCH), []):
        head = later(page.get("last_edited_time"), head)
    return head
