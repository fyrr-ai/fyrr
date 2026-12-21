"""Team and public Guru cards from a single collection."""

import re
from base64 import b64encode
from collections.abc import Iterator
from datetime import UTC, datetime
from urllib.parse import unquote_to_bytes

from .. import _http
from .._delegated import DelegatedSnapshot
from .._html import text
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from .config import GURU_ID, Profile, Scope, Settings

_SEARCH = "/api/v1/search/query"


def _cards(api) -> Iterator[dict]:
    # Guru places an opaque token in the next-page Link. Never follow a supplied URL.
    link_pattern = re.compile(
        rf"<\s*{re.escape(api.origin + _SEARCH)}\?token=((?:[\w.~+/=-]|%[\da-fA-F]{{2}})+)"
        r'\s*>\s*;\s*rel="next(?:-page)?"(?:;\s*title="Next Page")?',
        re.ASCII,
    )
    tokens: set[bytes] = set()
    path = _SEARCH + "?queryType=cards&showArchived=false"
    error = ValueError("guru_pagination_invalid")
    while True:
        result, headers = api.get_with_headers(path, params={})
        cards = _http.entries(result, error)
        link = headers.get("Link")
        if len(cards) > 50 or (not cards and (tokens or link is not None)):
            raise error
        if link is None:
            yield from cards
            return
        match = link_pattern.fullmatch(link)
        if not match:
            raise error
        token = unquote_to_bytes(match[1])
        if token in tokens:
            raise error
        tokens.add(token)
        path = _SEARCH + "?token=" + match[1]
        yield from cards


def _document(card, identity: str, collection: str) -> Document:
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
    return Document(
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
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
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

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if not isinstance(profile, Profile):
            raise ValueError("guru_profile_invalid")
        auth = _auth(profile.username, profile.user_token.reveal())
        limit = self.context.limits.document_max_bytes
        visible = set()
        # A user token can read other collections. Only request IDs that
        # the collection token just proved in scope.
        with client(self.context.settings.api_endpoint, auth) as api:
            for root, revision in current.items():
                card = _personal_card(api, root.removeprefix("guru:card:"))
                if card is None:
                    continue
                doc = _selected(card, self.context.scope.collection_id)
                if doc and doc.upsert((), limit).source_revision == revision:
                    visible.add(root)
        return visible

    def documents(self) -> Iterator[Document]:
        collection = self.context.scope.collection_id
        settings = self.context.settings
        auth = _auth(collection, settings.collection_token.reveal())
        seen: set[str] = set()
        with client(settings.api_endpoint, auth) as api:
            for card in _cards(api):
                doc = _selected(card, collection)
                if card["id"] in seen or len(seen) >= _http.MAX_ENTRIES:
                    raise ValueError("guru_pagination_invalid")
                seen.add(card["id"])
                if doc:
                    yield doc


def _selected(card: dict, collection: str) -> Document | None:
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
    if visibility != "PRIVATE" and not card["archived"]:
        return _document(card, identity, collection)
    return None
