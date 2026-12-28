"""Published BookStack pages in selected books."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings

_COUNT = 100


def _page_id(page, book: int) -> int:
    if (
        not isinstance(page, dict)
        or type(page.get("book_id")) is not int
        or page["book_id"] != book
    ):
        raise ValueError("bookstack_book_mismatch")
    identity = page.get("id")
    if (
        type(identity) is not int
        or not 0 < identity < 2**63
        or type(page.get("draft")) is not bool
        or page.keys() & {"error", "errors", "partial"}
    ):
        raise ValueError("bookstack_page_invalid")
    return identity


def _published_pages(api, book: int) -> Iterator[int]:
    offset = previous = total = 0
    while True:
        params = {"filter[book_id]": book, "sort": "+id", "count": _COUNT, "offset": offset}
        result, headers = api.get_with_headers("/api/pages", params=params)
        error = ValueError("bookstack_pagination_invalid")
        if (
            not isinstance(result, dict)
            or result.keys() != {"data", "total"}
            or type(result["total"]) is not int
            or result["total"] < 0
            or "Link" in headers
        ):
            raise error
        rows = entries(result.get("data"), error)
        offset += len(rows)
        # A new page has the highest ID, so it joins at the end.
        if (
            result["total"] < total
            or offset > result["total"]
            or len(rows) > _COUNT
            or (not rows and offset < result["total"])
        ):
            raise error
        if result["total"] > MAX_ENTRIES:
            raise ValueError("document_limit")
        total = result["total"]
        for row in rows:
            identity = _page_id(row, book)
            if identity <= previous:
                raise error
            previous = identity
            if not row["draft"]:
                yield identity
        if offset == total:
            return


def _document(page, book: int, identity: int, origin: str) -> Document:
    if _page_id(page, book) != identity or page["draft"]:
        raise ValueError("bookstack_page_mismatch")
    # Rendered HTML expands includes, which can pull text from another book.
    title, html = page.get("name"), page.get("raw_html")
    try:
        updated = datetime.fromisoformat(page.get("updated_at"))
        if updated.tzinfo is None:
            raise ValueError
        updated = updated.astimezone(UTC)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("bookstack_page_invalid") from None
    if not isinstance(title, str) or not title.strip() or not isinstance(html, str):
        raise ValueError("bookstack_page_invalid")
    return Document(
        f"bookstack:page:{identity}",
        "bookstack-page",
        f"{origin}/link/{identity}",
        title,
        text(html),
        project=str(book),
        updated_at=updated,
    )


class BookStack(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        token_id, secret = settings.token_id.reveal(), settings.token_secret.reveal()
        # A colon in either component would make the account boundary ambiguous.
        if token_id == secret or not all(
            re.fullmatch(r"[a-zA-Z0-9_-]+", part) for part in (token_id, secret)
        ):
            raise ConfigError("settings", "invalid BookStack token components")
        with client(settings.api_endpoint, {"Authorization": f"Token {token_id}:{secret}"}) as api:
            for book in self.context.scope.book_ids:
                for page_id in _published_pages(api, book):
                    page = api.get(f"/api/pages/{page_id}", params={})
                    yield _document(page, book, page_id, api.origin)
