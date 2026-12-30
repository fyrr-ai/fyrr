"""Published Outline documents with fixed or per-document readers."""

import re
from collections.abc import Iterator
from datetime import datetime
from urllib.parse import urlsplit

from .. import _http
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from .config import UUID, Scope, Settings

_WORKSPACE_LIMIT = 100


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
    url = row.get("url")
    title, text = row.get("title"), row.get("text")
    if (
        not isinstance(url, str)
        or not re.fullmatch(r"/doc/[\w~-]+", url)
        or not isinstance(title, str)
        or not isinstance(text, str)
    ):
        raise ValueError("outline_document_invalid")
    return Document(
        f"outline:document:{row['id']}",
        "outline-document",
        origin + url,
        title.strip() or "Untitled",
        text,
        project=collection,
        updated_at=_timestamp(row.get("updatedAt")),
    )


def _page(result, offset: int, limit: int, documents: bool) -> tuple[list, int]:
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
        or page["limit"] != limit
        or page["total"] < 0
        or len(rows) != min(limit, max(0, page["total"] - offset))
    ):
        raise error
    if page["total"] > _http.MAX_ENTRIES:
        raise ValueError("document_limit") if documents else error
    return rows, page["total"]


def _rows(client, path: str, *, limit: int = 25, **filters) -> Iterator[dict]:
    # Outline supplies nextPath even on the last page. Repeat filters locally.
    offset = 0
    total = None
    documents = path == "/api/documents.list"
    previous: set[str] = set()
    seen: set[str] = set()
    while total is None or offset < total:
        result = client.post_read(path, json={**filters, "limit": limit, "offset": offset})
        rows, count = _page(result, offset, limit, documents)
        if total is not None and count != total:
            if not documents:
                raise ValueError("outline_pagination_invalid")
            # A deletion can skip a row. Publishing an older draft preserves createdAt,
            # so growth can also shift the page boundary and repeat an earlier row.
            if count < total or any(
                isinstance(row.get("id"), str) and row["id"] in seen for row in rows
            ):
                previous.update(seen)
                seen.clear()
                offset, total = 0, None
                continue
        for row in rows:
            identity = row.get("id")
            if (
                not isinstance(identity, str)
                or not re.fullmatch(UUID, identity)
                or identity in seen
            ):
                if documents:
                    raise ValueError("outline_document_invalid")
                if path == "/api/documents.users":
                    raise ValueError("outline_user_invalid")
                raise ValueError("outline_pagination_invalid")
            seen.add(identity)
            if identity not in previous:
                yield row
        total = count
        offset += len(rows)


class Outline(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        return client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.api_key.reveal()}"}
        )

    def _collections(self, api) -> set[str]:
        scope = self.context.scope
        wildcard = scope.collections == ("*",)
        named = set(scope.collections or ())
        allowed = set()
        for row in _rows(api, "/api/collections.list", limit=_WORKSPACE_LIMIT):
            identity = row["id"]
            if wildcard:
                if "ownerId" not in row or row.get("permission", "") not in (
                    None,
                    "read",
                    "read_write",
                    "admin",
                ):
                    raise ValueError("outline_visibility_invalid")
                if row["permission"] is None and self.context.permissions == "fixed":
                    continue
            elif identity not in named:
                continue
            if row.get("ownerId") is None:
                allowed.add(identity)
        return allowed.difference(scope.exclude or ())

    def documents(self) -> Iterator[Document]:
        collection = self.context.scope.collection_id
        with self._client() as api:
            allowed = self._collections(api) if collection is None else None
            filters = {"collectionId": collection} if collection else {"limit": _WORKSPACE_LIMIT}
            for row in _rows(
                api,
                "/api/documents.list",
                statusFilter=["published"],
                sort="createdAt",
                direction="ASC",
                **filters,
            ):
                project = row.get("collectionId")
                if not isinstance(project, str) or not re.fullmatch(UUID, project):
                    raise ValueError("outline_visibility_invalid")
                if allowed is None or project in allowed:
                    yield _document(row, collection or project, api.origin)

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
                readers = []
                for user in _rows(api, "/api/documents.users", id=root.rsplit(":", 1)[1]):
                    if (
                        user.get("isSuspended") is False
                        and user.get("deletedAt", True) is None
                        and user.get("lastActiveAt") is not None
                    ):
                        _timestamp(user["lastActiveAt"])
                        readers.append(f"usr:outline:{host}:{user['id']}")
                result[root] = Grant(revision, tuple(sorted(readers)))
        return result
