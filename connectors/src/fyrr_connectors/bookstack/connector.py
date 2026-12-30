"""Published BookStack pages in selected books."""

import re
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from typing import Self

from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document, Grant
from .._snapshot_http import client
from ..config import ConfigError
from .config import SLUG, Scope, Settings


def _page_id(page, book: int | None) -> int:
    if (
        not isinstance(page, dict)
        or type(page.get("book_id")) is not int
        or not 0 < page["book_id"] < 2**63
        or (book is not None and page["book_id"] != book)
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


def _rows(api, path: str, book: int | None = None) -> Iterator[dict]:
    count = 100 if book is not None else 500
    filters = {"filter[book_id]": book} if book is not None else {}
    offset = previous = total = restarts = 0
    emitted: set[int] = set()
    error = ValueError("bookstack_pagination_invalid")
    while True:
        params = {**filters, "sort": "+id", "count": count, "offset": offset}
        result, headers = api.get_with_headers(path, params=params)
        if (
            not isinstance(result, dict)
            or result.keys() != {"data", "total"}
            or type(result["total"]) is not int
            or result["total"] < 0
            or "Link" in headers
        ):
            raise error
        rows = entries(result["data"], error)
        size = result["total"]
        if size > MAX_ENTRIES:
            raise ValueError("document_limit")
        # API_MAX_ITEM_COUNT can be lower than the requested count.
        if len(rows) > count or (
            size >= total and (offset + len(rows) > size or (not rows and offset < size))
        ):
            raise error
        for row in rows:
            identity = _page_id(row, book) if path == "/api/pages" else row.get("id")
            if type(identity) is not int or not previous < identity < 2**63:
                raise error
            previous = identity
            if size < total or identity in emitted:
                continue
            if len(emitted) >= MAX_ENTRIES:
                raise ValueError("document_limit")
            emitted.add(identity)
            yield row
        if size < total:
            # Offsets shifted left. Start over to recover the row before this offset.
            if path != "/api/pages" or restarts == 3:
                raise error
            restarts += 1
            offset = previous = total = 0
            continue
        total = size
        offset += len(rows)
        if offset == total:
            return


def _books(api, scope: Scope) -> dict[int, str]:
    catalog = {}
    for row in _rows(api, "/api/books"):
        name = row.get("slug")
        if (
            not isinstance(name, str)
            or not SLUG.fullmatch(name)
            or name in catalog
            or row.keys() & {"error", "errors", "partial"}
        ):
            raise ValueError("bookstack_book_invalid")
        catalog[name] = row["id"]
    wanted = set(catalog) if scope.books == ("*",) else set(scope.books or ())
    excluded = set(scope.exclude or ())
    if not wanted <= catalog.keys() or not excluded <= catalog.keys() or not wanted - excluded:
        raise ValueError("bookstack_selection_invalid")
    return {catalog[name]: name for name in wanted - excluded}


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

    _personal = False
    _selected: dict[int, str] | None = None

    def _delegate(self, profile: Principal) -> Self:
        # Page grants can be visible even when the reader's book list is empty.
        reader = super()._delegate(profile)
        reader._personal = True
        reader._selected = self._selected
        return reader

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        try:
            return super()._visible(profile, current)
        except ValueError as error:
            if getattr(error, "status", None) in (401, 403, 404):
                return set()
            raise

    def access(self) -> dict[str, Grant]:
        if self.context.scope.books:
            self._scan_failures = FILE_SCAN_FAILURES | {
                "http_failure",
                "response_invalid",
                "bookstack_book_mismatch",
                "bookstack_page_invalid",
                "bookstack_page_mismatch",
                "bookstack_pagination_invalid",
            }
            # Validate the selection before revoking the last reader's grants.
            if not self.context.settings.profiles:
                with self._client() as api:
                    _books(api, self.context.scope)
        return super().access()

    def _client(self):
        settings = self.context.settings
        token_id, secret = settings.token_id.reveal(), settings.token_secret.reveal()
        # A colon in either component would make the account boundary ambiguous.
        if token_id == secret or not all(
            re.fullmatch(r"[a-zA-Z0-9_-]+", part) for part in (token_id, secret)
        ):
            raise ConfigError("settings", "invalid BookStack token components")
        return client(settings.api_endpoint, {"Authorization": f"Token {token_id}:{secret}"})

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        with self._client() as api:
            if scope.books and not self._personal:
                self._selected = _books(api, scope)
            books: Iterable[int | None] = scope.book_ids or (None,)
            for book in books:
                for row in _rows(api, "/api/pages", book):
                    identity, project = row["id"], row["book_id"]
                    if row["draft"]:
                        continue
                    if self._selected is not None:
                        if project not in self._selected:
                            continue
                        if row.get("book_slug", self._selected[project]) != self._selected[project]:
                            raise ValueError("bookstack_book_mismatch")
                    try:
                        page = api.get(f"/api/pages/{identity}", params={})
                    except ValueError as error:
                        if self._personal or getattr(error, "status", None) != 404:
                            raise
                        # A missing detail is only a deletion if the listing agrees.
                        if any(r["id"] == identity for r in _rows(api, "/api/pages", book)):
                            raise
                        continue
                    yield _document(page, project, identity, api.origin)
