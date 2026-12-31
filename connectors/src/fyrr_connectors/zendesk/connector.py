"""Anonymous Help Center articles or Support tickets with public comments."""

import hashlib
import json
import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime
from itertools import chain
from time import time

from .. import _http
from .._delegated import DelegatedSnapshot, anonymous_access
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Delete, Location, Section
from ..config import ConfigError
from ..connector import ContentBatch, ContentBatcher, ListingBatch
from .config import Scope, Settings

_PAGE_SIZE = 100
_EXPORT_SIZE = 1000
_REFRESH_SECONDS = 15 * 60
_REFRESH_SIZE = 1000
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
    size = _PAGE_SIZE
    seen: set[str] = set()
    while True:
        if data is None:
            try:
                data = client.get(path, params=params)
            except ValueError as exc:
                if key != "comments" or exc.args != ("response_limit",) or size == 1:
                    raise
                # Retry from the same cursor. Zendesk sends several forms of each body.
                size //= 2
                params["page[size]"] = str(size)
                continue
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


def _show_many(client, ids: list[int]) -> list[dict]:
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
    return tickets


def _ticket(client, ticket) -> Document | None:
    identity = ticket["id"]
    if ticket.get("status") == "deleted" or ticket.get("is_public") is False:
        return None
    title, status = ticket.get("subject"), ticket.get("status")
    if (
        ticket.get("is_public") is not True
        or "subject" not in ticket
        or not isinstance(title, str | None)
        or status not in ("new", "open", "pending", "hold", "solved", "closed")
    ):
        raise ValueError("zendesk_ticket_invalid")

    if not title or not title.strip():
        title = f"Ticket #{identity}"

    # The description can contain an internal first comment. Read text only
    # from comments carrying an explicit public flag.
    link = f"{client.origin}/agent/tickets/{identity}"
    root = f"zendesk:ticket:{identity}"
    return Document(root, "zendesk-ticket", link, title, "", project=str(identity), status=status)


def _comments(client, identity: int) -> Iterator[tuple[int, str]]:
    seen: set[int] = set()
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
        yield cid, body


def _tickets(client, ids: list[int]) -> Iterator[Document]:
    for ticket in _show_many(client, ids):
        if not (doc := _ticket(client, ticket)):
            continue
        published = False
        for cid, body in _comments(client, ticket["id"]):
            if not published:
                yield doc
                published = True
            if body.strip():
                yield Document(
                    f"{doc.root_id}:comment:{cid}",
                    "zendesk-comment",
                    doc.source_uri,
                    doc.title,
                    body,
                    project=doc.project,
                )
        if not published:
            raise ValueError("zendesk_visibility_invalid")


def _export(api, position, seen, size):
    # Zendesk defaults to human agents and otherwise omits AI agent tickets.
    params = {"support_type_scope": "all"}
    params["cursor" if isinstance(position, str) else "start_time"] = position
    while True:
        if size < _EXPORT_SIZE:
            params["per_page"] = size
        try:
            page = api.get("/api/v2/incremental/tickets/cursor", params=params)
            break
        except ValueError as exc:
            if exc.args != ("response_limit",) or size == 1:
                raise
            size //= 2
    error = ValueError("invalid_page")
    if not isinstance(page, dict) or page.keys() & {"error", "errors", "partial", "truncated"}:
        raise error
    tickets = _entries(page.get("tickets"), error)
    after, end = page.get("after_cursor"), page.get("end_of_stream")
    if (
        len(tickets) > size
        or not isinstance(end, bool)
        or not isinstance(after, str)
        or not re.fullmatch(r"[!-~]{1,4096}", after)
        or (after in seen and (tickets or not end or position != after))
        or (not tickets and not end)
    ):
        raise error
    ids: set[int] = set()
    for ticket in tickets:
        identity = ticket.get("id")
        if (
            type(identity) is not int
            or not 0 < identity < 1 << 63
            or identity in ids
            or "truncated" in ticket
        ):
            raise ValueError("invalid_snapshot")
        ids.add(identity)
    return tickets, after, end, size


def _refresh(api, ids, *, confirm=False):
    # A missing ticket needs a second complete read. Never infer a delete from a failure.
    for offset in range(0, len(ids), _PAGE_SIZE):
        group = ids[offset : offset + _PAGE_SIZE]
        try:
            tickets = _show_many(api, group)
        except ValueError as exc:
            if exc.args != ("response_limit",) or len(group) == 1:
                raise
            tickets = None
        if tickets is None:
            mid = len(group) // 2
            yield from _refresh(api, group[:mid], confirm=confirm)
            yield from _refresh(api, group[mid:], confirm=confirm)
            continue
        missing = set(group) - {t["id"] for t in tickets}
        if confirm:
            for identity in missing:
                yield {"id": identity, "status": "deleted"}
        elif missing:
            yield from _refresh(api, sorted(missing), confirm=True)
        yield from tickets


class Zendesk(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        super().__init__(context)
        if context.scope.tickets and context.permissions != "fixed":
            raise ConfigError("scope.tickets", 'requires permissions = "fixed"')

    def _client(self):
        settings = self.context.settings
        token = settings.access_token
        if token is None:
            raise ConfigError("settings.access_token", "required for tickets")
        bearer = token.reveal()
        if not re.fullmatch(r"[!-~]+", bearer):
            raise ValueError("zendesk_token_invalid")
        return client(settings.api_endpoint, {"Authorization": f"Bearer {bearer}"})

    def access(self) -> dict[str, Grant]:
        if self.context.scope.ticket_ids is not None:
            return super().access()
        return anonymous_access(self)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        if scope.ticket_ids is not None:
            with self._client() as api:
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

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        # Only the export and the rotating checks can prove removals. A delta
        # must never be treated as a complete list, even when it is empty.
        if self.context.scope.tickets is None:
            yield from super().listing(cursor)

    def _thread(self, api, ticket, prefix):
        doc = _ticket(api, ticket)
        if not doc:
            return None
        limit = self.context.limits.document_max_bytes
        change = doc.upsert(self.context.readers, limit)
        # Document.upsert already replaces lone surrogates in the subject.
        subject = change.sections[0].text
        if subject == "\0":
            return None
        digest = hashlib.sha256(change.source_revision.encode())
        sections = list(change.sections)
        size = len(subject.encode())
        public = False
        for cid, body in _comments(api, ticket["id"]):
            public = True
            if body.strip():
                encoded = body.encode("utf-8", "replace")
                size += len(encoded)
                if size > limit or "\0" in body:
                    return None
                body = encoded.decode()
                digest.update(json.dumps([cid, body]).encode())
                sections.append(
                    Section(text=body, location=Location(kind="message", label=str(cid)))
                )
        if not public:
            return None
        return replace(change, source_revision=prefix + digest.hexdigest(), sections=sections)

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        ctx = self.context
        if ctx.scope.tickets is None:
            yield from super().content(cursor)
            return
        days = ctx.scope.since_days
        scope = [ctx.settings.api_endpoint, days, sorted(ctx.readers)]
        prefix = hashlib.sha256(json.dumps(scope).encode()).hexdigest() + ":"
        now = int(time())
        pending = {}
        if ctx.full or not cursor or not cursor.startswith(prefix):
            position, due, marker = now - days * 86400 if days else 0, 0, 0
        else:
            position, due, marker, *extra = json.loads(cursor[len(prefix) :])
            if extra:
                [pending] = extra

        def checkpoint():
            state: list[object] = [position, due, marker]
            if pending:
                state.append(pending)
            return prefix + json.dumps(state)

        durable = checkpoint()
        batcher = ContentBatcher(ctx.limits)
        known: dict[str, str] = {}
        previous: set[str] = set()
        touched: set[int] = set()

        def changes(tickets):
            for ticket in tickets:
                identity = ticket["id"]
                root = f"zendesk:ticket:{identity}"
                previous.discard(root)
                try:
                    change = self._thread(api, ticket, prefix)
                except ValueError as exc:
                    if exc.args != ("response_limit",):
                        raise
                    change = None
                touched.add(identity)
                if change is not None:
                    if known.get(root) == change.source_revision:
                        continue
                    row = batcher.encode(change)
                    if not batcher.oversized(row) and self._fits_preparation(row, known):
                        known[root] = change.source_revision
                        if len(known) - len(previous) > MAX_ENTRIES:
                            raise ValueError("document_limit")
                        yield row
                        continue
                # Quarantine would keep newly private replies visible to fixed readers.
                if known.pop(root, None) is not None or not ctx.next_revisions:
                    yield batcher.encode(Delete(root_id=root))

        def send(rows):
            for row in rows:
                if batcher.full or not batcher.fits(row):
                    yield ContentBatch(changes=batcher.take()[1], cursor=durable)
                batcher.add(row)

        seen: set[str] = {position} if isinstance(position, str) else set()
        size = pending.get("per_page", _EXPORT_SIZE)
        with self._client() as api:
            while True:
                tickets, after, end, size = _export(api, position, seen, size)
                # An idle poll needs neither comments nor the writer's revision pages.
                if not touched and (tickets or now >= due):
                    known = ctx.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
                    previous = {k for k, v in known.items() if not v.startswith(prefix)}
                # Revisit a ticket that changed during pagination in a fresh revision view.
                if any(t["id"] in touched for t in tickets):
                    return
                before = len(touched)
                try:
                    yield from send(changes(tickets))
                except ValueError as exc:
                    if exc.args != ("request_limit",) or len(tickets) <= 1:
                        raise
                    # Only Zendesk can issue the next cursor. Replay a smaller
                    # page from this position, including already published rows.
                    pending["per_page"] = max(len(tickets) // 2, len(touched) - before)
                    yield ContentBatch(changes=batcher.take()[1], cursor=checkpoint())
                    return
                position = after
                seen.add(after)
                if end:
                    pending.pop("per_page", None)
                if end and not due:
                    # Drop documents from an earlier scope or the per-reply layout
                    # only after the new export has reached the end, even across runs.
                    yield from send(batcher.encode(Delete(root_id=k)) for k in sorted(previous))
                    due = int(time()) + _REFRESH_SECONDS
                if batcher or checkpoint() != durable:
                    durable = checkpoint()
                    yield ContentBatch(changes=batcher.take()[1], cursor=durable)
                if end:
                    break
                # Stop between pages if the next one might exceed this run's budget.
                if api.pages + 1 + size > _http.MAX_PAGES:
                    return

            # Budget two lookups per group before retries, as for comment pages.
            refresh_cost = _REFRESH_SIZE + 2 * (_REFRESH_SIZE // _PAGE_SIZE)
            if now >= due and api.pages + refresh_cost <= _http.MAX_PAGES:
                # The export need not report a redaction. Resume behind the last ID
                # checked, wrapping around only after reaching the largest ID.
                ids = sorted(
                    int(k.removeprefix("zendesk:ticket:")) for k in known.keys() - previous
                )
                rotated = [i for i in ids if i > marker] + [i for i in ids if i <= marker]
                group = rotated[: pending.get("remaining", _REFRESH_SIZE)]
                targets = [i for i in group if i not in touched]
                # Responses can be unordered. On resume, check the first ID on
                # its own so a long tail cannot keep it behind the budget.
                if "remaining" in pending:
                    tickets = chain(_refresh(api, targets[:1]), _refresh(api, targets[1:]))
                else:
                    tickets = _refresh(api, targets)
                try:
                    yield from send(changes(tickets))
                except ValueError as exc:
                    if exc.args != ("request_limit",):
                        raise
                    # Only a complete prefix can move the marker. Leave the rest due.
                    stop = next(j for j, i in enumerate(group) if i not in touched)
                    if stop:
                        marker = group[stop - 1]
                    elif "remaining" in pending or len(group) == 1:
                        raise
                    pending["remaining"] = len(group) - stop
                    yield ContentBatch(changes=batcher.take()[1], cursor=checkpoint())
                    return
                pending.pop("remaining", None)
                marker = group[-1] if group else 0
                due = now + _REFRESH_SECONDS
                yield ContentBatch(changes=batcher.take()[1], cursor=checkpoint())
