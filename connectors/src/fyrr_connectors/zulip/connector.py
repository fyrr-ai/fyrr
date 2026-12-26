"""Messages in one Zulip channel."""

import json
from base64 import b64encode
from collections.abc import Iterator
from datetime import UTC, datetime
from urllib.parse import urlsplit

from .._filters import attributes, name
from .._html import text
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from .config import Scope, Settings

_COUNT = 100


def _page(data, anchor: int) -> tuple[list, bool]:
    match data:
        case {
            "result": "success",
            "anchor": returned,
            "found_anchor": False,
            "found_oldest": bool(oldest),
            "found_newest": bool(newest),
            "history_limited": False,
            "messages": list(messages),
        } if (
            type(returned) is int
            and returned == anchor
            and (anchor != 0 or oldest)
            and len(messages) <= _COUNT
            and (newest or len(messages) == _COUNT)
            and data.get("ignored_parameters_unsupported", []) == []
        ):
            return messages, newest
        case _:
            raise ValueError("zulip_page_invalid")


def _message(item, stream: int, origin: str, anchor: int) -> Document:
    match item:
        case {
            "type": "stream",
            "stream_id": channel,
        } if type(channel) is int and channel == stream:
            pass
        case _:
            raise ValueError("zulip_scope_mismatch")
    match item:
        case {
            "id": identity,
            "content_type": "text/html",
            "content": str(html),
            "subject": str(topic),
            "timestamp": sent,
        } if type(identity) is int and anchor < identity < 2**63:
            pass
        case _:
            raise ValueError("zulip_message_invalid")
    updated = item.get("last_edit_timestamp", sent)
    if type(sent) is not int or type(updated) is not int or not 0 <= sent <= updated:
        raise ValueError("zulip_timestamp_invalid")
    try:
        stamp = datetime.fromtimestamp(updated, UTC)
    except (ValueError, OverflowError, OSError):
        raise ValueError("zulip_timestamp_invalid") from None
    return Document(
        root_id=f"zulip:{stream}:{identity}",
        source_type="zulip-message",
        source_uri=f"{origin}/#narrow/channel/{stream}/near/{identity}",
        title=topic.strip() or f"Zulip message {identity}",
        text=text(html),
        project=str(stream),
        attributes=attributes(project_name=name(item, "display_recipient")),
        updated_at=stamp,
    )


class Zulip(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        credentials = f"{settings.bot_email}:{settings.api_key.reveal()}"
        auth = b64encode(credentials.encode()).decode()
        return client(settings.api_endpoint, {"Authorization": f"Basic {auth}"})

    def documents(self) -> Iterator[Document]:
        stream = self.context.scope.stream_id
        narrow = json.dumps([{"operator": "channel", "operand": stream}])
        anchor = 0
        with self._client() as api:
            while True:
                data = api.get(
                    "/api/v1/messages",
                    params={
                        "narrow": narrow,
                        "anchor": anchor,
                        "include_anchor": "false",
                        "num_before": 0,
                        "num_after": _COUNT,
                        "apply_markdown": "true",
                    },
                )
                messages, newest = _page(data, anchor)
                for item in messages:
                    yield _message(item, stream, api.origin, anchor)
                    anchor = item["id"]
                if newest:
                    return

    def access(self) -> dict[str, Grant]:
        stream = self.context.scope.stream_id
        path = f"/api/v1/streams/{stream}"
        with self._client() as api:
            channel = api.get(path, params={})
            match channel:
                case {
                    "result": "success",
                    "stream": {
                        "stream_id": identity,
                        "history_public_to_subscribers": bool(history),
                        "is_archived": bool(archived),
                    },
                } if type(identity) is int and identity == stream:
                    if not history or archived:
                        return {}
                case _:
                    raise ValueError("zulip_channel_invalid")
            subscribed = api.get(path + "/members", params={})
            directory = api.get("/api/v1/users", params={})
            match subscribed, directory:
                case (
                    {"result": "success", "subscribers": list(ids)},
                    {"result": "success", "members": list(users)},
                ):
                    pass
                case _:
                    raise ValueError("zulip_members_invalid")
            if any(type(uid) is not int or not 0 < uid < 2**63 for uid in ids):
                raise ValueError("zulip_subscriber_invalid")
            subscribers = set(ids)
            if len(subscribers) != len(ids):
                raise ValueError("zulip_subscriber_invalid")
            seen = set()
            eligible = set()
            for user in users:
                match user:
                    case {"user_id": uid, "is_active": bool(active), "is_bot": bool(bot)} if (
                        type(uid) is int and 0 < uid < 2**63 and uid not in seen
                    ):
                        seen.add(uid)
                        if uid in subscribers and active and not bot:
                            eligible.add(uid)
                    case _:
                        raise ValueError("zulip_user_invalid")
            host = urlsplit(api.origin).netloc.lower()
            readers = tuple(f"usr:zulip:{host}:{uid}" for uid in sorted(eligible))
        if not readers:
            return {}
        return {
            root: Grant(revision, readers) for root, revision in self._access_revisions().items()
        }
