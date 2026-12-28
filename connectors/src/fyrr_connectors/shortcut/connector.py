"""Shortcut stories and epics with their comments, through REST API v4."""

import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import parse_qs, urlsplit

from .._filters import name
from .._http import entries
from .._snapshot import Document, Snapshot
from .._snapshot_http import _Client, client
from ..arrow import Section, Upsert
from ..confluence.connector import _parts
from ..local_files import _fit
from .config import Scope, Settings

_PAGE = 100
_KINDS = {
    "stories": ("story", "created_at", "workflow_state"),
    "epics": ("epic", "updated_at", "epic_state"),
}


def _cursor(url, path: str) -> str:
    try:
        link = urlsplit(url)
        query = parse_qs(link.query, strict_parsing=True)
        [cursor] = query.pop("cursor")
    except (AttributeError, KeyError, TypeError, ValueError):
        raise ValueError("shortcut_page_invalid") from None
    if link.path != path or link.fragment or query:
        raise ValueError("shortcut_page_invalid")
    return cursor


def _rows(api, path: str, params: dict[str, str]) -> Iterator[dict]:
    invalid = ValueError("shortcut_page_invalid")
    params = {"limit": str(_PAGE), **params}
    cursors: set[str] = set()
    seen: set[int] = set()
    unnamed = announced = 0
    while True:
        data = api.get(path, params=params)
        if not isinstance(data, dict):
            raise invalid
        rows = entries(data.get("entities"), invalid)
        total = data.get("total_items")
        if (
            type(total) is not int
            or total < 0
            or data.get("current_items") != len(rows)
            or len(rows) > _PAGE
        ):
            raise invalid
        announced = max(announced, total)
        for row in rows:
            identity = row.get("id")
            if identity is None:
                unnamed += 1
            elif type(identity) is not int:
                raise invalid
            elif identity in seen:
                continue
            else:
                seen.add(identity)
            yield row
        if not data.get("next_page_url"):
            if len(seen) + unnamed < announced:
                raise invalid
            return
        cursor = _cursor(data["next_page_url"], path)
        if cursor in cursors:
            raise invalid
        cursors.add(cursor)
        params = {"cursor": cursor}


def _link(url, workspace: str) -> str:
    link = urlsplit(url)
    if (
        link.scheme != "https"
        or link.netloc != "app.shortcut.com"
        or not link.path.startswith(f"/{workspace}/")
        or any(c.isspace() or not c.isprintable() for c in url)
    ):
        raise ValueError
    return url


def _comments(rows: list[dict], workspace: str) -> list[tuple[str, str]]:
    found = {}
    try:
        for row in rows:
            if row["deleted"] is True:
                continue
            identity, text = row["id"], row["text"]
            if (
                row["deleted"] is not False
                or type(identity) is not int
                or identity in found
                or not isinstance(text, str)
            ):
                raise ValueError
            found[identity] = text, _link(row["app_url"], workspace)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise ValueError("shortcut_comment_invalid") from None
    return [found[identity] for identity in sorted(found)]


@dataclass(frozen=True)
class _Item(Document):
    api: _Client
    path: str
    workspace: str
    comments: dict

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        rows, total = self.comments["entities"], self.comments["total_items"]
        if len(rows) < total:
            rows = list(_rows(self.api, self.path + "/comments", {}))
            if len(rows) < total:
                raise ValueError("shortcut_comment_invalid")
        sections = list(change.sections)
        revision = hashlib.sha256(change.source_revision.encode())
        size = len(sections[0].text.encode())
        for text, link in _comments(rows, self.workspace):
            text = text.encode("utf-8", "replace").decode()
            if not text.strip():
                continue
            for section in _parts(f"Comment on {_fit(self.title)}:", text, link):
                sections.append(section)
                size += len(section.text.encode())
                revision.update(json.dumps(section.text).encode())
        if len(sections) == 1:
            return change
        if size > limit or any("\0" in section.text for section in sections):
            sections = [Section(text="\0")]
        return replace(change, sections=sections, source_revision=revision.hexdigest())


def _item(row: dict, kind: str, state: str, api, path: str, workspace: str) -> _Item:
    try:
        identity, title, description = row["id"], row["name"], row["description"]
        updated = datetime.fromisoformat(row["updated_at"])
        comments = row["comments"]
        rows, total = comments["entities"], comments["total_items"]
        requester = row["requester"]
        if (
            row["entity_type"] != kind
            or not isinstance(row[state]["name"], str)
            or (requester is not None and not isinstance(requester["name"], str))
            or type(identity) is not int
            or identity < 1
            or not isinstance(title, str)
            or not isinstance(description, str | None)
            or type(row["archived"]) is not bool
            or updated.tzinfo is None
            or not isinstance(rows, list)
            or comments["current_items"] != len(rows)
            or type(total) is not int
            or total < 0
        ):
            raise ValueError
        uri = _link(row["app_url"], workspace)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise ValueError("shortcut_item_invalid") from None
    return _Item(
        root_id=f"shortcut:{workspace}:{kind}:{identity}",
        source_type=f"shortcut-{kind}",
        source_uri=uri,
        title=title.strip() or f"{kind.capitalize()} {identity}",
        text=description or "",
        api=api,
        path=f"{path}/{identity}",
        workspace=workspace,
        comments=comments,
        project=workspace,
        status=name(row[state], "name"),
        author=name(requester, "name"),
        updated_at=updated,
    )


class Shortcut(Snapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings, scope = self.context.settings, self.context.scope
        workspace = scope.workspace
        headers = {"Authorization": f"Bearer {settings.api_token.reveal()}"}
        with client(settings.api_endpoint, headers, quota=self.context) as api:
            match api.get("/api/v4/whoami", params={}):
                case {"entity": {"workspace": {"slug": slug}}} if slug == workspace:
                    pass
                case _:
                    raise ValueError("shortcut_workspace_mismatch")
            for resource, (kind, order, state) in _KINDS.items():
                path = f"/api/v4/{workspace}/{resource}"
                params = {
                    "order_by": order,
                    "order_dir": "asc",
                    "filter": "include_archived" if scope.include_archived else "exclude_archived",
                }
                for row in _rows(api, path, params):
                    item = _item(row, kind, state, api, path, workspace)
                    if scope.include_archived or not row["archived"]:
                        yield item
