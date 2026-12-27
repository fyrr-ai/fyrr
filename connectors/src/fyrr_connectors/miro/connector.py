"""Textual items on a single Miro board."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings


def _item(item: dict, board: str) -> Document | None:
    kind = item.get("type")
    if (
        not isinstance(kind, str)
        or not kind.strip()
        or ("boardId" in item and item["boardId"] != board)
        or item.keys() & {"error", "errors", "partial"}
    ):
        raise ValueError("miro_item_invalid")
    if kind not in ("text", "sticky_note", "shape", "card", "frame"):
        return None
    try:
        identity = item["id"]
        updated = None
        if "modifiedAt" in item:
            updated = datetime.fromisoformat(item["modifiedAt"])
            if updated.tzinfo is None:
                raise ValueError
            updated = updated.astimezone(UTC)
        data = item.get("data", {})
        if not isinstance(data, dict) or not re.fullmatch(r"[0-9]+", identity):
            raise ValueError
        title = data.get("title", "") if kind in ("card", "frame") else ""
        if "data" not in item or (kind == "sticky_note" and "content" not in data):
            # Keep the listed ID in quarantine. Missing content proves no access.
            body = "\0"
        elif kind in ("text", "sticky_note"):
            body = data["content"]
        elif kind == "card":
            body = data.get("description", "")
        else:
            body = data.get("content", "") if kind == "shape" else ""
        if not isinstance(title, str) or not isinstance(body, str):
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("miro_item_invalid") from None
    title, body = text(title), text(body)
    if not title and not body:
        return None
    return Document(
        f"miro:{board}:{identity}",
        f"miro-{kind.replace('_', '-')}",
        f"https://miro.com/app/board/{board}/?moveToWidget={identity}",
        title or kind.replace("_", " ").capitalize(),
        body,
        project=board,
        updated_at=updated,
    )


class Miro(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        board = self.context.scope.board_id
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not re.fullmatch(r"[!-~]+", token):
            raise ValueError("miro_token_invalid")
        params = {"limit": "50"}
        seen: set[str] = set()
        total = None
        count = 0
        auth = {"Authorization": f"Bearer {token}"}
        with client(settings.api_endpoint, auth, quota=self.context) as api:
            while True:
                try:
                    page, headers = api.get_with_headers(f"/v2/boards/{board}/items", params=params)
                except ValueError as exc:
                    # Keep the HTTP status for the host's independent recovery hint.
                    status = getattr(exc, "status", 0)
                    if status == 401:
                        exc.args = ("miro_token_refused",)
                    elif status == 429 or status >= 500:
                        exc.args = ("http_failure",)
                    raise
                error = ValueError("miro_page_invalid")
                if (
                    not isinstance(page, dict)
                    or page.keys() - {"data", "type", "size", "limit", "links", "cursor", "total"}
                    or "Link" in headers
                ):
                    raise error
                items = entries(page.get("data"), error)
                links = page.get("links", {})
                if "total" in page:
                    if type(page["total"]) is not int or total not in (None, page["total"]):
                        raise error
                    total = page["total"]
                count += len(items)
                size = page.get("size", len(items))
                limit = page.get("limit", 50)
                if (
                    type(size) is not int
                    or size != len(items)
                    or type(limit) is not int
                    or limit != 50
                    or len(items) > 50
                    or (total is not None and count > total)
                    or (total is not None and "cursor" not in page and count != total)
                    or not isinstance(links, dict)
                    or ("next" in links and "cursor" not in page)
                ):
                    raise error
                for item in items:
                    if doc := _item(item, board):
                        yield doc
                if "cursor" not in page:
                    return
                cursor = page["cursor"]
                if (
                    not items
                    or not isinstance(cursor, str)
                    or not cursor.strip()
                    or len(cursor) > 4096
                    or cursor in seen
                ):
                    raise error
                seen.add(cursor)
                params["cursor"] = cursor
