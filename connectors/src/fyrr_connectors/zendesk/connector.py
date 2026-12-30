"""Anonymous Help Center articles or selected Support tickets with public comments."""

import re
from collections.abc import Iterator
from datetime import datetime

from .. import _http
from .._delegated import DelegatedSnapshot, anonymous_access
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document, Grant
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings

_PAGE_SIZE = 100
_FIRST_PAGE = {"page[size]": str(_PAGE_SIZE)}


def _entries(value, error):
    items = entries(value, error)
    if any(item.keys() & {"error", "errors", "partial"} for item in items):
        raise error
    return items


def _page(data, key: str, seen: set[str]):
    error = ValueError("zendesk_pagination_invalid")
    if not isinstance(data, dict) or data.keys() - {key, "meta", "links"}:
        raise error
    meta = data.get("meta")
    if (
        not isinstance(meta, dict)
        or meta.keys() - {"has_more", "after_cursor", "before_cursor"}
        or not isinstance(meta.get("has_more"), bool)
        or not isinstance(data.get("links", {}), dict)
    ):
        raise error
    more = meta["has_more"]
    items = _entries(data.get(key), ValueError(f"zendesk_{key}_invalid"))
    # A full final page can be followed by an empty page with a null cursor.
    cursor = meta.get("after_cursor")
    if len(items) > _PAGE_SIZE or (more and (not items or cursor is None)):
        raise error
    if cursor is not None and (
        not isinstance(cursor, str)
        or not cursor
        or cursor != cursor.strip()
        or len(cursor) > 4096
        or cursor in seen
    ):
        raise error
    return items, cursor if more else None


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _section(client, path: str, *, _retry):
    """The first page of a section's articles, or None if Zendesk has no such section."""
    client.count_request()
    url = client.origin + path
    with _http.response(client.session, "GET", url, params=_FIRST_PAGE) as response:
        if response.status_code == 404:
            # A wrong origin or a proxy also answers 404, but without Zendesk's error.
            failure = ValueError("http_failure")
            body = _http.read_body(response, _http.MAX_RESPONSE, failure)
            match _http.decode_json(body, failure):
                case {"error": "RecordNotFound"}:
                    return None
        data = _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if not isinstance(data, (dict, _http.Retry)):
            raise ValueError("zendesk_pagination_invalid")
        return data


def _items(client, path: str, key: str, data=None) -> Iterator[dict]:
    """The items of every page. `data`: the first page, if it was read already."""
    params = dict(_FIRST_PAGE)
    seen: set[str] = set()
    while True:
        if data is None:
            data = client.get(path, params=params)
        items, cursor = _page(data, key, seen)
        yield from items
        if cursor is None:
            return
        seen.add(cursor)
        params["page[after]"] = cursor
        data = None


def _published(article) -> bool:
    # Zendesk accepts either segment field. A restriction in either takes precedence.
    draft = article.get("draft")
    segment = article.get("user_segment_id")
    segments = article.get("user_segment_ids", [])
    if (
        not isinstance(draft, bool)
        or ("user_segment_id" not in article and "user_segment_ids" not in article)
        or not isinstance(segments, list)
        or any(type(i) is not int or i <= 0 for i in segments)
        or (segment is not None and (type(segment) is not int or segment <= 0))
    ):
        raise ValueError("zendesk_visibility_invalid")
    return not draft and segment is None and not segments


def _document(
    article, origin: str, locale: str, expected_section: int | None, seen: set[int]
) -> Document | None:
    section = article.get("section_id")
    if (
        article.get("locale") != locale
        or type(section) is not int
        or not 0 < section < 1 << 63
        or (expected_section is not None and section != expected_section)
    ):
        raise ValueError("zendesk_scope_mismatch")
    # A restricted duplicate must invalidate an earlier public copy.
    identity = article.get("id")
    if type(identity) is not int or not 0 < identity < 1 << 63 or identity in seen:
        raise ValueError("zendesk_article_invalid")
    if len(seen) >= MAX_ENTRIES:
        raise ValueError("document_limit")
    seen.add(identity)
    if not _published(article):
        return None

    title, body = article.get("title"), article.get("body")
    try:
        updated = datetime.fromisoformat(article.get("updated_at"))
    except (ValueError, TypeError):
        raise ValueError("zendesk_article_invalid") from None
    if (
        not isinstance(title, str)
        or not title.strip()
        or "body" not in article
        or not isinstance(body, str | None)
        or updated.tzinfo is None
    ):
        raise ValueError("zendesk_article_invalid")
    return Document(
        f"zendesk:article:{locale}:{identity}",
        "zendesk-article",
        f"{origin}/hc/{locale}/articles/{identity}",
        title,
        text(body or ""),
        project=str(section),
        updated_at=updated,
    )


def _tickets(client, ids: list[int]) -> Iterator[Document]:
    # Show Multiple Tickets accepts up to 100 IDs in one response.
    data = client.get("/api/v2/tickets/show_many", params={"ids": ",".join(map(str, ids))})
    error = ValueError("zendesk_ticket_invalid")
    if (
        not isinstance(data, dict)
        or data.keys() - {"tickets", "next_page", "previous_page", "count"}
        or data.get("next_page") is not None
        or data.get("previous_page") is not None
    ):
        raise error
    remaining = set(ids)
    tickets = _entries(data.get("tickets"), error)
    count = data.get("count", len(tickets))
    if type(count) is not int or count != len(tickets):
        raise error
    for ticket in tickets:
        identity = ticket.get("id")
        if type(identity) is not int or identity not in remaining:
            raise error
        remaining.remove(identity)
        if ticket.get("status") == "deleted" or ticket.get("is_public") is False:
            continue
        title, status = ticket.get("subject"), ticket.get("status")
        if (
            ticket.get("is_public") is not True
            or "subject" not in ticket
            or not isinstance(title, str | None)
            or status not in ("new", "open", "pending", "hold", "solved", "closed")
        ):
            raise error

        if not title or not title.strip():
            title = f"Ticket #{identity}"

        # The description can contain an internal first comment. Read text only
        # from comments carrying an explicit public flag.
        link = f"{client.origin}/agent/tickets/{identity}"
        root = f"zendesk:ticket:{identity}"
        seen: set[int] = set()
        published = False
        for item in _items(client, f"/api/v2/tickets/{identity}/comments", "comments"):
            cid = item.get("id")
            if (
                type(cid) is not int
                or not 0 < cid < 1 << 63
                or cid in seen
                or not isinstance(item.get("public"), bool)
                or type(item.get("ticket_id", identity)) is not int
                or item.get("ticket_id", identity) != identity
            ):
                raise ValueError("zendesk_comment_invalid")
            if len(seen) >= MAX_ENTRIES:
                raise ValueError("document_limit")
            seen.add(cid)
            if not item["public"]:
                continue
            body = item.get("plain_body")
            if not isinstance(body, str):
                raise ValueError("zendesk_comment_invalid")
            if not published:
                yield Document(
                    root, "zendesk-ticket", link, title, "", project=str(identity), status=status
                )
                published = True
            if body.strip():
                yield Document(
                    f"{root}:comment:{cid}",
                    "zendesk-comment",
                    link,
                    title,
                    body,
                    project=str(identity),
                )
        if not published:
            raise ValueError("zendesk_visibility_invalid")


class Zendesk(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def access(self) -> dict[str, Grant]:
        if self.context.scope.ticket_ids is not None:
            return super().access()
        return anonymous_access(self)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        token = settings.access_token
        if scope.ticket_ids is not None:
            if token is None:
                raise ConfigError("settings.access_token", "required for tickets")
            bearer = token.reveal()
            if not re.fullmatch(r"[!-~]+", bearer):
                raise ValueError("zendesk_token_invalid")
            with client(settings.api_endpoint, {"Authorization": f"Bearer {bearer}"}) as api:
                yield from _tickets(api, scope.ticket_ids)
            return
        sections = (None,) if scope.sections is not None else scope.section_ids
        assert sections is not None and scope.locale is not None
        seen: set[int] = set()
        base = f"/api/v2/help_center/{scope.locale}"
        with client(settings.api_endpoint, {}) as api:
            for section in sections:
                if section is None:
                    path, first = f"{base}/articles", None
                else:
                    path = f"{base}/sections/{section}/articles.json"
                    # Only a specific section can disappear without failing the scan.
                    if (first := _section(api, path)) is None:
                        continue
                for article in _items(api, path, "articles", first):
                    if doc := _document(article, api.origin, scope.locale, section, seen):
                        yield doc
