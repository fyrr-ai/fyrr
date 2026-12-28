"""GitBook pages from the active revision of one space."""

import re
from collections import deque
from collections.abc import Iterator
from datetime import datetime

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
from .config import ENTITY_ID, Scope, Settings


def _identity(value) -> str:
    if not isinstance(value, str) or not re.fullmatch(ENTITY_ID, value):
        raise ValueError("gitbook_id_invalid")
    return value


def _validate(item, space: str, revision: str) -> None:
    if (
        not isinstance(item, dict)
        or item.get("space", space) != space
        or item.get("revision", revision) != revision
        or item.get("draft", False) is not False
        or item.get("truncated", False) is not False
        or item.keys() & {"deletedAt", "error", "errors", "next", "partial"}
    ):
        raise ValueError("gitbook_revision_invalid")


def _children(item) -> list:
    return entries(item.get("pages"), ValueError("gitbook_tree_invalid"))


def _pages(tree, space: str, revision: str) -> Iterator[dict]:
    _validate(tree, space, revision)
    pending = deque(_children(tree))
    seen: set[str] = set()
    while pending:
        page = pending.popleft()
        _validate(page, space, revision)
        identity = _identity(page.get("id"))
        if identity in seen:
            raise ValueError("gitbook_tree_invalid")
        if len(seen) >= MAX_ENTRIES:
            raise ValueError("document_limit")
        seen.add(identity)
        kind = page.get("type")
        if kind == "link" and "pages" not in page:
            continue
        if kind not in ("group", "document"):
            raise ValueError("gitbook_tree_invalid")
        pending.extend(_children(page))
        if kind == "document":
            yield page


def _document(page, detail, space: str, revision: str) -> Document:
    _validate(detail, space, revision)
    children = [_identity(p.get("id")) for p in page["pages"]]
    fields = ("id", "type", "title", "documentId", "description", "urls")
    if any(detail.get(key) != page.get(key) for key in fields) or children != [
        p.get("id") for p in _children(detail)
    ]:
        raise ValueError("gitbook_page_mismatch")

    title = detail.get("title")
    description = detail.get("description", "")
    markdown = detail.get("markdown")
    urls = detail.get("urls")
    url = urls.get("app") if isinstance(urls, dict) else None
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(description, str)
        or not isinstance(markdown, str)
        or not isinstance(url, str)
        or not re.match(rf"https://app\.gitbook\.com/(?:o/[\w-]+/)?s/{space}(?:/|$)", url)
    ):
        raise ValueError("gitbook_page_invalid")
    updated = None
    if "updatedAt" in detail:
        try:
            updated = datetime.fromisoformat(detail["updatedAt"])
        except (TypeError, ValueError):
            raise ValueError("gitbook_timestamp_invalid") from None
        if updated.tzinfo is None:
            raise ValueError("gitbook_timestamp_invalid")
    return Document(
        f"gitbook:{space}:{page['id']}",
        "gitbook-page",
        url,
        title,
        "\n\n".join(filter(None, (description, markdown))),
        project=space,
        updated_at=updated,
    )


class GitBook(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        space = self.context.scope.space_id
        path = f"/v1/spaces/{space}"
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid GitBook token")
        with client(settings.api_endpoint, {"Authorization": f"Bearer {token}"}) as api:
            # Only the space selects a revision. Pin both the tree and every body to it.
            info = api.get(path, params={})
            if (
                not isinstance(info, dict)
                or info.get("object") != "space"
                or info.get("id") != space
            ):
                raise ValueError("gitbook_space_invalid")
            revision = _identity(info.get("revision"))
            _validate(info, space, revision)
            base = f"{path}/revisions/{revision}"
            tree, headers = api.get_with_headers(f"{base}/pages", params={})
            if "Link" in headers:
                raise ValueError("gitbook_tree_invalid")
            for page in _pages(tree, space, revision):
                detail = api.get(
                    f"{base}/page/{page['id']}",
                    params={"format": "markdown", "dereferenced": "false"},
                )
                yield _document(page, detail, space, revision)
