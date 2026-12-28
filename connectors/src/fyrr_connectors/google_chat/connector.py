"""Text messages in a named Google Chat space with history enabled."""

import re
from collections.abc import Iterator
from datetime import datetime
from functools import cached_property

from .. import _http
from .._delegated import DelegatedSnapshot
from .._snapshot import Document
from .config import Scope, Settings


def _messages(api, space: str) -> Iterator[dict]:
    params = {"showDeleted": "false", "pageSize": "100"}
    seen: set[str] = set()
    error = ValueError("google_chat_page_invalid")
    while True:
        page, headers = api.get_with_headers(f"/v1/{space}/messages", params=params)
        if (
            not isinstance(page, dict)
            or page.keys() - {"messages", "nextPageToken"}
            or "Link" in headers
        ):
            raise error
        # The API returns {} for an empty space, never as proof of a later page.
        if not page and not seen:
            return
        items = _http.entries(page.get("messages"), error)
        if len(items) > 100:
            raise error
        yield from items
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]{1,4096}", token) or token in seen:
            raise error
        seen.add(token)
        params["pageToken"] = token


def _updated(item: dict) -> datetime:
    try:
        created = datetime.fromisoformat(item["createTime"])
        edited = datetime.fromisoformat(item.get("lastUpdateTime", item["createTime"]))
        if created.tzinfo and edited.tzinfo and edited >= created:
            return edited
    except (KeyError, TypeError, ValueError):
        pass
    raise ValueError("google_chat_message_invalid")


class GoogleChat(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    @cached_property
    def _client(self):
        return self.context.settings.sessions(
            "chat.spaces.readonly",
            "chat.messages.readonly",
            subject=self.context.settings.subject,
            quota=self.context,
            invalid_token=ValueError("google_chat_token_invalid"),
        )

    def documents(self) -> Iterator[Document]:
        identity = self.context.scope.space_id
        space = f"spaces/{identity}"
        with self._client() as api:
            info = api.get(f"/v1/{space}", params={})
            match info:
                case {
                    "name": name,
                    "spaceType": "SPACE",
                    "spaceHistoryState": "HISTORY_ON",
                    "displayName": str(title),
                } if name == space and title.strip() and "error" not in info:
                    pass
                case _:
                    raise ValueError("google_chat_space_invalid")
            # A private or deleted copy must not coexist with a public copy in one scan.
            seen: set[str] = set()
            for item in _messages(api, space):
                resource = item.get("name")
                parent = item.get("space", {})
                if (
                    not isinstance(resource, str)
                    or not re.fullmatch(
                        f"{space}/messages/[A-Za-z0-9_-]+(?:[.][A-Za-z0-9_-]+)?", resource
                    )
                    or not isinstance(parent, dict)
                    or parent.get("name", space) != space
                    or parent.get("spaceHistoryState", "HISTORY_ON") != "HISTORY_ON"
                    or parent.get("spaceType", "SPACE") != "SPACE"
                    or resource in seen
                ):
                    raise ValueError("google_chat_message_invalid")
                if len(seen) >= _http.MAX_ENTRIES:
                    raise ValueError("document_limit")
                seen.add(resource)
                if item.keys() & {"privateMessageViewer", "deleteTime", "deletionMetadata"}:
                    continue
                body = item.get("text", "")
                if not isinstance(body, str):
                    raise ValueError("google_chat_message_invalid")
                if body.strip():
                    yield Document(
                        f"google-chat:{identity}:{resource.rsplit('/', 1)[1]}",
                        "google-chat-message",
                        f"{api.origin}/v1/{resource}",
                        title,
                        body,
                        project=identity,
                        updated_at=_updated(item),
                    )
