"""Published Outline documents in one collection with fixed or per-document readers."""

import re
from collections.abc import Iterator
from datetime import datetime
from urllib.parse import urlsplit

from .. import _http
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from .config import UUID, Scope, Settings

_LIMIT = 25


def _timestamp(value) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("outline_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("outline_timestamp_invalid")
    return stamp


def _document(row, collection: str, origin: str) -> Document:
    if (
        row.get("collectionId") != collection
        or row.get("archivedAt", True) is not None
        or row.get("deletedAt", True) is not None
        or row.get("isCollectionDeleted") is not False
        or row.get("template", False) is not False
        or row.get("draft", False) is not False
    ):
        raise ValueError("outline_visibility_invalid")
    _timestamp(row.get("publishedAt"))
    identity, url = row.get("id"), row.get("url")
    title, text = row.get("title"), row.get("text")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(UUID, identity)
        or not isinstance(url, str)
        or not re.fullmatch(r"/doc/[\w~-]+", url)
        or not isinstance(title, str)
        or not isinstance(text, str)
    ):
        raise ValueError("outline_document_invalid")
    return Document(
        f"outline:document:{identity}",
        "outline-document",
        origin + url,
        title.strip() or "Untitled",
        text,
        project=collection,
        updated_at=_timestamp(row.get("updatedAt")),
    )


def _page(result, offset: int, total: int | None, grows: bool) -> tuple[list, int]:
    if (
        not isinstance(result, dict)
        or result.get("ok") is not True
        or result.get("status") != 200
        or "error" in result
        or result.get("errors", []) != []
    ):
        raise ValueError("outline_response_invalid")
    error = ValueError("outline_pagination_invalid")
    rows = _http.entries(result.get("data"), error)
    page = result.get("pagination")
    if (
        not isinstance(page, dict)
        or any(type(page.get(key)) is not int for key in ("offset", "limit", "total"))
        or page["offset"] != offset
        or page["limit"] != _LIMIT
        or page["total"] < 0
        or (total is not None and (page["total"] < total or (page["total"] > total and not grows)))
        or len(rows) != min(_LIMIT, page["total"] - offset)
    ):
        raise error
    if page["total"] > _http.MAX_ENTRIES:
        raise ValueError("document_limit") if grows else error
    return rows, page["total"]


def _rows(client, path: str, **filters) -> Iterator[dict]:
    # Outline supplies nextPath even on the last page. Repeat filters locally.
    offset = 0
    total = None
    # New documents join at the end. The users of a document have no such order.
    grows = filters.get("sort") == "createdAt"
    while total is None or offset < total:
        result = client.post_read(path, json={**filters, "limit": _LIMIT, "offset": offset})
        rows, total = _page(result, offset, total, grows)
        yield from rows
        offset += len(rows)


class Outline(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        return client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.api_key.reveal()}"}
        )

    def documents(self) -> Iterator[Document]:
        collection = self.context.scope.collection_id
        with self._client() as api:
            for row in _rows(
                api,
                "/api/documents.list",
                collectionId=collection,
                statusFilter=["published"],
                sort="createdAt",
                direction="ASC",
            ):
                yield _document(row, collection, api.origin)

    def access(self) -> dict[str, Grant]:
        eligible = {
            root: revision
            for root, revision in self._access_revisions().items()
            if self._known.get(root) == revision
        }
        # Even an empty reader list costs one request per eligible document.
        if len(eligible) > _http.MAX_PAGES:
            raise ValueError("request_limit")
        result = {}
        with self._client() as api:
            host = urlsplit(api.origin).netloc.lower()
            for root, revision in eligible.items():
                # Outline resolves document, collection and group access for this document.
                seen: set[str] = set()
                readers = []
                for user in _rows(api, "/api/documents.users", id=root.rsplit(":", 1)[1]):
                    identity = user.get("id")
                    if (
                        not isinstance(identity, str)
                        or not re.fullmatch(UUID, identity)
                        or identity in seen
                    ):
                        raise ValueError("outline_user_invalid")
                    seen.add(identity)
                    if (
                        user.get("isSuspended") is False
                        and user.get("deletedAt", True) is None
                        and user.get("lastActiveAt") is not None
                    ):
                        _timestamp(user["lastActiveAt"])
                        readers.append(f"usr:outline:{host}:{identity}")
                result[root] = Grant(revision, tuple(sorted(readers)))
        return result
