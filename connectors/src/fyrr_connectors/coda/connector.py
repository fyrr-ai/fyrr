"""Visible canvas pages in one Coda document."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from urllib.parse import parse_qs

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, MAX_RESPONSE, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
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
        if "href" in data or path.endswith("/content"):
            _query(data.get("href"), path)
        items = entries(data.get("items"), error)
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
        for item in items:
            if item.keys() & {"error", "errors", "partial", "truncated"}:
                raise error
            identity = item.get("id")
            if (
                not isinstance(identity, str)
                or not re.fullmatch(r"[a-zA-Z0-9_-]{1,512}", identity)
                or identity in seen
                or len(seen) >= MAX_ENTRIES
            ):
                raise ValueError("coda_id_invalid")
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
                size += len(text.encode()) + bool(lines)
                if size > MAX_RESPONSE:
                    raise ValueError("coda_content_limit")
                lines.append(text)
            case _:
                raise ValueError("coda_line_invalid")
    return "\n".join(lines)


def _document(client, page: dict, doc: str, pages: str) -> Document | None:
    path = f"{pages}/{page['id']}"
    _query(page.get("href"), path)
    match page:
        case {
            "type": "page",
            "contentType": ("canvas" | "embed" | "syncPage") as kind,
            "isHidden": bool(hidden),
            "isEffectivelyHidden": bool(effective),
            "name": str(title),
            "browserLink": str(url),
        }:
            if hidden and not effective:
                raise ValueError("coda_page_invalid")
            if effective or kind != "canvas":
                return None
        case _:
            raise ValueError("coda_page_invalid")
    subtitle = page.get("subtitle", "")
    if (
        not title.strip()
        or not isinstance(subtitle, str)
        or not re.fullmatch(_ORIGIN + rf"/d/[^/?#\\\s]*_d{doc}/[^/?#\\\s]+", url)
    ):
        raise ValueError("coda_page_invalid")
    updated = None
    if "updatedAt" in page:
        try:
            updated = datetime.fromisoformat(page["updatedAt"])
            if updated.tzinfo is None:
                raise ValueError
            updated = updated.astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            raise ValueError("coda_timestamp_invalid") from None
    body = _body(client, f"{path}/content")
    return Document(
        f"coda:{doc}:{page['id']}",
        "coda-page",
        url,
        title,
        "\n\n".join(filter(None, (subtitle, body))),
        project=doc,
        updated_at=updated,
    )


class Coda(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        doc = self.context.scope.doc_id
        pages = f"/apis/v1/docs/{doc}/pages"
        settings = self.context.settings
        token = settings.api_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.api_token", "invalid Coda token")
        headers = {"Authorization": f"Bearer {token}", "X-Coda-Doc-Version": "latest"}
        with client(settings.api_endpoint, headers) as api:
            for page in _items(api, pages):
                if document := _document(api, page, doc, pages):
                    yield document
