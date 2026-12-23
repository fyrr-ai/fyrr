"""Visible cards on a single open Trello board."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings

_LIMIT = 1000


def _get(api, path, params):
    data, headers = api.get_with_headers(path, params=params)
    if "Link" in headers or "Content-Range" in headers:
        raise ValueError("trello_response_incomplete")
    return data


def _card(item, board: str, seen: set[str]) -> Document | None:
    if item.get("idBoard") != board:
        raise ValueError("trello_board_mismatch")
    identity = item.get("id")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(r"[a-f0-9]{24}", identity)
        or identity in seen
        or item.keys() & {"error", "errors", "partial"}
    ):
        raise ValueError("trello_card_invalid")
    seen.add(identity)
    if item.get("closed") is True:
        return None
    try:
        title = item["name"].strip()
        link = item.get("shortLink")
        updated = datetime.fromisoformat(item["dateLastActivity"])
        if (
            item["closed"] is not False
            or (link is not None and not re.fullmatch(r"[a-zA-Z0-9]+", link))
            or not isinstance(item["desc"], str)
            or updated.tzinfo is None
        ):
            raise ValueError
        updated = updated.astimezone(UTC)
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("trello_card_invalid") from None
    return Document(
        f"trello:card:{identity}",
        "trello-card",
        f"https://trello.com/c/{link}" if link else f"https://api.trello.com/1/cards/{identity}",
        # The API creates cards without a name.
        title or f"Card {link or identity}",
        item["desc"],
        project=board,
        updated_at=updated,
    )


class Trello(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        board = self.context.scope.board_id
        path = f"/1/boards/{board}"
        settings = self.context.settings
        key, token = settings.api_key.reveal(), settings.token.reveal()
        if key == token or not all(
            re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", value) for value in (key, token)
        ):
            raise ConfigError("settings", "invalid Trello credentials")
        auth = f'OAuth oauth_consumer_key="{key}", oauth_token="{token}"'
        with client(settings.api_endpoint, {"Authorization": auth}) as api:
            info = _get(api, path, {"fields": "closed"})
            if not isinstance(info, dict) or info.get("id") != board:
                raise ValueError("trello_board_mismatch")
            if info.keys() & {"error", "errors", "partial"}:
                raise ValueError("trello_board_invalid")
            if info.get("closed") is True:
                return
            if info.get("closed") is not False:
                raise ValueError("trello_board_invalid")
            params = {
                "filter": "visible",
                "limit": str(_LIMIT),
                "fields": "idBoard,closed,name,desc,dateLastActivity,shortLink",
            }
            data = _get(api, path + "/cards", params)
            cards = entries(data, ValueError("trello_response_invalid"))
            # The filtered collection has no completion marker at the API cap.
            if len(cards) >= _LIMIT:
                raise ValueError("trello_board_too_large")
            seen: set[str] = set()
            for item in cards:
                if doc := _card(item, board, seen):
                    yield doc
