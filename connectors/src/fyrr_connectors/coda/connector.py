"""Visible canvas pages in selected Coda documents."""

import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import parse_qs

from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._http import MAX_ENTRIES, MAX_RESPONSE, entries
from .._item_scan import ItemError, ItemScan
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
from ..connector import ListingBatch
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, check_text
from .config import Scope, Settings

_ORIGIN = r"https://(?:coda\.io|docs\.superhuman\.com)"


def _query(link, path: str) -> str:
    if isinstance(link, str) and len(link) <= 16384:
        base, _, query = link.partition("?")
        if re.fullmatch(_ORIGIN + re.escape(path), base) and "#" not in query:
            return query
    raise ValueError("coda_scope_mismatch")


def _items(client, path: str) -> Iterator[dict]:
    tokens: set[str] = set()
    seen: set[str] = set()
    count = 0
    content = path.endswith("/content")
    params: dict[str, str] = {}
    while True:
        data, headers = client.get_with_headers(path, params=params)
        error = ValueError("coda_pagination_invalid")
        if (
            not isinstance(data, dict)
            or "Link" in headers
            or data.keys() & {"error", "errors", "partial"}
            or data.get("truncated", False) is not False
        ):
            raise error
        if "href" in data or content:
            _query(data.get("href"), path)
        items = data.get("items")
        if not isinstance(items, list):
            raise error
        more = "nextPageToken" in data or "nextPageLink" in data
        if not items and (tokens or more):
            raise error
        if more:
            token = data.get("nextPageToken")
            if (
                not isinstance(token, str)
                or not token.strip()
                or len(token) > 4096
                or token in tokens
            ):
                raise error
            # The token carries the original query. Never follow a server-supplied URL.
            if "nextPageLink" in data:
                query = _query(data["nextPageLink"], path)
                if parse_qs(query, keep_blank_values=True).get("pageToken") != [token]:
                    raise error
            tokens.add(token)
            params = {"pageToken": token}
        for item in entries(items, ItemError("coda_line_invalid") if content else error):
            if item.keys() & {"error", "errors", "partial", "truncated"}:
                raise error
            count += 1
            if count > MAX_ENTRIES:
                if content:
                    raise ItemError("coda_content_limit")
                raise ValueError("document_limit")
            identity = item.get("id")
            if not isinstance(identity, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,512}", identity):
                if content:
                    raise ItemError("coda_line_invalid")
                item["id"] = None
            elif identity in seen:
                raise ValueError("coda_id_invalid")
            else:
                seen.add(identity)
            yield item

        if not more:
            return


def _body(client, path: str) -> str:
    lines: list[str] = []
    size = 0
    for item in _items(client, path):
        match item:
            case {"type": "line", "itemContent": {"format": "plainText", "content": str(text)}}:
                try:
                    size += len(text.encode()) + bool(lines)
                except UnicodeEncodeError:
                    raise ItemError("coda_line_invalid") from None
                if size > MAX_RESPONSE:
                    raise ItemError("coda_content_limit")
                lines.append(text)
            case _:
                raise ItemError("coda_line_invalid")
    return "\n".join(lines)


def _document(client, page: dict, doc: str, pages: str) -> Document | None:
    path = f"{pages}/{page['id']}"
    _query(page.get("href"), path)
    match page:
        case {
            "type": "page",
            "isHidden": bool(hidden),
            "isEffectivelyHidden": bool(effective),
        }:
            if hidden and not effective:
                raise ValueError("coda_page_invalid")
            kind = page.get("contentType")
            if effective or kind in ("embed", "syncPage"):
                return None
            if kind != "canvas":
                raise ItemError("coda_page_invalid")
        case _:
            raise ValueError("coda_page_invalid")
    title, url = page.get("name"), page.get("browserLink")
    subtitle = page.get("subtitle", "")
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(url, str)
        or not isinstance(subtitle, str)
        or not re.fullmatch(_ORIGIN + rf"/d/[^/?#\\\s]*_d{doc}/[^/?#\\\s]+", url)
    ):
        raise ItemError("coda_page_invalid")
    try:
        check_text("source_uri", url, MAX_URI_BYTES)
    except ValueError:
        raise ItemError("coda_page_invalid") from None
    updated = None
    if "updatedAt" in page:
        try:
            updated = datetime.fromisoformat(page["updatedAt"])
            if updated.tzinfo is None:
                raise ValueError
            updated = updated.astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            raise ItemError("coda_timestamp_invalid") from None
    try:
        body = _body(client, f"{path}/content")
    except ValueError as error:
        if error.args == ("response_limit",):
            raise ItemError("coda_content_limit") from None
        if error.args == ("response_invalid",):
            raise ItemError("coda_line_invalid") from None
        raise
    return Document(
        f"coda:{doc}:{page['id']}",
        "coda-page",
        url,
        title,
        "\n\n".join(filter(None, (subtitle, body))),
        project=doc,
        updated_at=updated,
    )


class Coda(DelegatedSnapshot[Settings, Scope], ItemScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _unread_reason(self, root: str) -> str | None:
        doc = root.partition(":")[2].partition(":")[0]
        return self._unread_parts.get(root) or self._unread_parts.get(doc)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        for batch in super().listing(cursor):
            # Without the writer's revisions we cannot restore the missing IDs.
            if self._unread_parts and self.context.next_revisions is None:
                batch = replace(batch, complete=False)
            yield batch

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.doc_id is not None:
            return super()._visible(profile, current)
        # A profile exhausting the shared request budget proves no revocation.
        self._scan_failures = FILE_SCAN_FAILURES
        reader = self._delegate(profile)
        # A late refusal invalidates even pages already read from this document.
        return {
            root
            for root, revision in reader._access_revisions().items()
            if current.get(root) == revision and not reader._unread_reason(root)
        }

    def _pages(self, api, doc: str) -> Iterator[Document]:
        pages = f"/apis/v1/docs/{doc}/pages"
        for page in _items(api, pages):
            root = f"coda:{doc}:{page['id']}"
            if not page["id"] or len(root.encode()) > MAX_ID_BYTES:
                self._skipped = ValueError("coda_id_invalid")
                continue
            try:
                document = _document(api, page, doc, pages)
            except ValueError as error:
                if getattr(error, "status", None) in (404, 410):
                    if self.context.scope.doc_ids:
                        # Keep a vanished page until two listings omit it.
                        self._unread_parts[root] = "not_found"
                        continue
                    self._failure = ItemError("coda_line_invalid")
                elif isinstance(error, ItemError):
                    self._failure = error.with_traceback(None)
                else:
                    raise
                document = Document(root, "coda-page", "https://coda.io" + pages, "", "\0")
            if document:
                yield document

    def _items(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        token = settings.api_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.api_token", "invalid Coda token")
        headers = {"Authorization": f"Bearer {token}", "X-Coda-Doc-Version": "latest"}
        with client(settings.api_endpoint, headers) as api:
            if scope.doc_id is not None:
                yield from self._pages(api, scope.doc_id)
                return
            assert scope.doc_ids
            for doc in scope.doc_ids:
                if doc in (scope.exclude or ()):
                    continue
                try:
                    yield from self._pages(api, doc)
                except ValueError as error:
                    status = getattr(error, "status", 0)
                    if status in (403, 404) and not getattr(error, "transient", False):
                        self._unread_parts[doc] = "forbidden" if status == 403 else "not_found"
                    elif status == 400 or 500 <= status < 600:
                        self._unread_parts.setdefault(doc, "transient_failure")
                    else:
                        raise
