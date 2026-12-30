"""Published Guru cards from one or more collections."""

import re
from base64 import b64encode
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import unquote_to_bytes

from .. import _http
from .._delegated import DelegatedSnapshot
from .._html import text
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Upsert
from ..config import ConfigError
from ..connector import ListingBatch
from .config import COLLECTION_ID, GURU_ID, Profile, Scope, Settings

_SEARCH = "/api/v1/search/query"
_COLLECTIONS = "/api/v1/collections"
_MANAGER = "/api/v1/search/cardmgr"


def _rows(api, endpoint: str, collection: str | None = None) -> Iterator[dict]:
    # Guru places an opaque token in the next-page Link. Never follow a supplied URL.
    link_pattern = re.compile(
        rf"<\s*{re.escape(api.origin + endpoint)}\?token=((?:[\w.~+/=-]|%[\da-fA-F]{{2}})+)"
        r'\s*>\s*;\s*rel="next(?:-page)?"(?:;\s*title="Next Page")?',
        re.ASCII,
    )
    tokens: set[bytes] = set()
    path = endpoint
    count = 0
    total = None
    if endpoint == _SEARCH:
        path += "?queryType=cards&showArchived=false"
    error = ValueError("guru_pagination_invalid")
    while True:
        if collection is None:
            result, headers = api.get_with_headers(path, params={})
        else:
            # Only the JSON search accepts collectionIds. Keep the Link header.
            query = {
                "collectionIds": [collection],
                "queryType": "cards",
                "showArchived": False,
                "maxResults": 50,
            }
            result, headers = api._request("POST", path, json=query)
        rows = _http.entries(result, error)
        link = headers.get("Link")
        if (
            (endpoint != _COLLECTIONS and len(rows) > 50)
            or (not rows and (tokens or link is not None))
            or (endpoint != _SEARCH and ("Content-Range" in headers or headers.get("X-Next-Page")))
        ):
            raise error
        if endpoint != _SEARCH:
            count += len(rows)
            for name in ("X-Total", "X-Total-Count"):
                if name in headers:
                    if total is not None and total != headers[name]:
                        raise error
                    total = headers[name]
            if link is None and total is not None and total != str(count):
                raise error
        if link is None:
            yield from rows
            return
        match = link_pattern.fullmatch(link)
        if not match:
            raise error
        token = unquote_to_bytes(match[1])
        if token in tokens:
            raise error
        tokens.add(token)
        path = endpoint + "?token=" + match[1]
        yield from rows


def _collections(api, scope: Scope) -> list[str]:
    wanted = set(scope.collections or ())
    excluded = set(scope.exclude or ())
    live: set[str] = set()
    selected = []
    for row in _rows(api, _COLLECTIONS):
        identity = row.get("id")
        if (
            not isinstance(identity, str)
            or not COLLECTION_ID.fullmatch(identity)
            or identity in live
            or row.keys() & {"error", "errors", "partial"}
        ):
            raise ValueError("guru_collection_mismatch")
        if len(live) >= _http.MAX_ENTRIES:
            raise ValueError("document_limit")
        live.add(identity)
        if identity not in excluded and ("*" in wanted or identity in wanted):
            selected.append(identity)
    if not selected or (wanted - {"*"}) - live or excluded - live:
        raise ValueError("guru_collection_mismatch")
    return selected


class _CollectionCard(Document):
    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Card IDs survive moves. Only multi-collection revisions need the
        # last indexed collection to isolate a failed search during deletion.
        change = super().upsert(readers, limit)
        return replace(change, source_revision=f"{self.project}:{change.source_revision}")


def _document(card, identity: str, collection: str, kind: type[Document]) -> Document:
    title, content, slug = card.get("preferredPhrase"), card.get("content"), card.get("slug")
    try:
        updated = datetime.fromisoformat(card.get("lastModified"))
        if updated.tzinfo is None:
            raise ValueError
        updated = updated.astimezone(UTC)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("guru_card_invalid") from None
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(content, str)
        or not isinstance(slug, str)
        or not re.fullmatch(r"[a-zA-Z0-9_-]+(?:/[\w-]+)?", slug)
    ):
        raise ValueError("guru_card_invalid")
    return kind(
        f"guru:card:{identity}",
        "guru-card",
        f"https://app.getguru.com/card/{slug}",
        title,
        text(content),
        project=collection,
        updated_at=updated,
    )


def _auth(login: str, token: str) -> dict[str, str]:
    encoded = b64encode(f"{login}:{token}".encode()).decode()
    return {"Authorization": f"Basic {encoded}"}


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _personal_card(api, identity: str, *, _retry):
    # Only an explicit denial or removal is local to this card. Other failures
    # invalidate the reader's entire pass, including earlier matches.
    api.count_request()
    url = f"{api.origin}/api/v1/cards/{identity}/extended"
    with _http.response(api.session, "GET", url) as response:
        if response.status_code in (403, 404, 410):
            return None
        card = _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if isinstance(card, _http.Retry):
            return card
        if not isinstance(card, dict) or card.get("id") != identity:
            raise ValueError("guru_card_mismatch")
        return card


class Guru(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _scan_failures = frozenset({"request_limit"})

    def __init__(self, context):
        super().__init__(context)
        if bool(context.scope.collection_id) != bool(context.settings.collection_token):
            raise ConfigError(
                "settings",
                "collection_id needs collection_token, collections needs username and user_token",
            )

    def _client(self):
        settings = self.context.settings
        login = self.context.scope.collection_id or settings.username
        token = settings.collection_token or settings.user_token
        assert login and token
        return client(settings.api_endpoint, _auth(login, token.reveal()))

    def access(self) -> dict[str, Grant]:
        # Clearing all profiles must still validate the primary selection.
        if self.context.scope.collections and not self.context.settings.profiles:
            with self._client() as api:
                _collections(api, self.context.scope)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if not isinstance(profile, Profile):
            raise ValueError("guru_profile_invalid")
        auth = _auth(profile.username, profile.user_token.reveal())
        limit = self.context.limits.document_max_bytes
        visible = set()
        # Ask only about cards the primary account just proved in scope.
        scope = self.context.scope
        with client(self.context.settings.api_endpoint, auth) as api:
            for root, revision in current.items():
                card = _personal_card(api, root.removeprefix("guru:card:"))
                if card is None:
                    continue
                collection = scope.collection_id or revision.partition(":")[0]
                doc = _selected(card, collection, scope)
                if doc and doc.upsert((), limit).source_revision == revision:
                    visible.add(root)
        return visible

    def _unread_reason(self, root: str) -> str | None:
        collection, sep, _ = self._known.get(root, "").partition(":")
        if sep:
            return self._unread_parts.get(collection)
        # A legacy revision cannot identify its collection during a partial walk.
        return "forbidden"

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        self._known = known
        return super()._confirm_roots(known, missing)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.collection_id:
            yield from super().listing(cursor)
            return
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _cards(self, api, collection: str) -> Iterator[dict]:
        if self.context.scope.collection_id:
            yield from _rows(api, _SEARCH)
            return
        cards = _rows(api, _MANAGER, collection)
        # Only a failure to open a collection is local. An interrupted page
        # sequence must stop the walk before it can delete anything.
        try:
            first = next(cards, None)
        except ValueError as error:
            status = getattr(error, "status", None)
            if status == 403 and not getattr(error, "transient", False):
                self._unread_parts[collection] = "forbidden"
            elif status == 500:
                self._unread_parts.setdefault(collection, "transient_failure")
            else:
                raise
            return
        if first is not None:
            yield first
            yield from cards

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        seen: set[str] = set()
        with self._client() as api:
            collections = [scope.collection_id] if scope.collection_id else _collections(api, scope)
            for collection in collections:
                for card in self._cards(api, collection):
                    doc = _selected(card, collection, scope)
                    if card["id"] in seen:
                        raise ValueError("guru_pagination_invalid")
                    if len(seen) >= _http.MAX_ENTRIES:
                        raise ValueError("document_limit")
                    seen.add(card["id"])
                    if doc:
                        yield doc


def _selected(card: dict, collection: str, scope: Scope) -> Document | None:
    parent, identity = card.get("collection"), card.get("id")
    if not isinstance(parent, dict) or parent.get("id") != collection:
        raise ValueError("guru_collection_mismatch")
    if not isinstance(identity, str) or not re.fullmatch(GURU_ID, identity):
        raise ValueError("guru_card_invalid")
    visibility = card.get("shareStatus")
    if (
        visibility not in ("TEAM", "PUBLIC", "PRIVATE")
        or card.keys() & {"error", "errors", "partial"}
        or type(card.get("archived")) is not bool
        or card.get("cardType") != "CARD"
        or card.get("draft", False) is not False
    ):
        raise ValueError("guru_visibility_invalid")
    if card["archived"] or visibility == "PRIVATE":
        return None
    if scope.collections == ("*",) and visibility != "TEAM":
        return None
    return _document(card, identity, collection, _CollectionCard if scope.collections else Document)
