"""Zulip messages in one channel or conversations across selected channels."""

import hashlib
import json
from base64 import b64encode
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from urllib.parse import urlsplit

from .. import _snapshot
from .._filters import attributes, name
from .._html import text
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from .config import Scope, Settings

_COUNT = 100


def _page(data, anchor: int, count: int) -> tuple[list, bool]:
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
            and len(messages) <= count
            and (newest or len(messages) == count)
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


def _messages(api, stream, *, topics=False):
    count = 1000 if topics else _COUNT
    narrow = json.dumps([{"operator": "channel", "operand": stream}])
    anchor = 0
    while True:
        params = {
            "narrow": narrow,
            "anchor": anchor,
            "include_anchor": "false",
            "num_before": 0,
            "num_after": count,
            "apply_markdown": "true",
        }
        if topics:
            params["allow_empty_topic_name"] = "true"
        data = api.get("/api/v1/messages", params=params)
        messages, newest = _page(data, anchor, count)
        for item in messages:
            doc = _message(item, stream, api.origin, anchor)
            yield item["subject"], doc
            anchor = item["id"]
        if newest:
            return


@dataclass
class _Topic:
    first: Document
    parts: list[str] = field(default_factory=list)
    size: int = 0

    def add(self, doc, limit):
        if doc.updated_at > self.first.updated_at:
            self.first = replace(self.first, updated_at=doc.updated_at)
        if self.size <= limit:
            self.size += len(doc.text.encode("utf-8", "replace")) + 2
            if self.size > limit:
                self.parts = ["\0"]
            else:
                self.parts.append(doc.text)

    def document(self, key, stream, channel):
        digest = hashlib.sha256(key.encode("utf-8", "replace")).hexdigest()
        return replace(
            self.first,
            root_id=f"zulip:{stream}:topic:{digest}",
            source_type="zulip-topic",
            title=self.first.title if key else "Zulip channel messages",
            text="\n\n".join(self.parts),
            attributes=attributes(project_name=channel),
        )


def _topics(api, stream, limit):
    topics: dict[str, _Topic] = {}
    for subject, doc in _messages(api, stream, topics=True):
        key = subject.lower()
        if key not in topics:
            if len(topics) >= _snapshot.MAX_ENTRIES:
                raise ValueError("document_limit")
            topics[key] = _Topic(doc, size=len(subject.encode("utf-8", "replace")))
        topics[key].add(doc, limit)
    return topics


def _catalog(api):
    data = api.get("/api/v1/streams", params={})
    invalid = ValueError("zulip_channel_invalid")
    match data:
        case {"result": "success", "streams": list(streams)} if streams:
            pass
        case _:
            raise invalid
    channels = {}
    for item in streams:
        match item:
            case {
                "stream_id": key,
                "name": str(label),
                "invite_only": bool(),
                "is_archived": bool(),
                "history_public_to_subscribers": bool(),
            } if type(key) is int and 0 < key < 2**63 and key not in channels and label.strip():
                channels[key] = item
            case _:
                raise invalid
    return channels


def _select(patterns, channels, missing, *, public_only):
    selected = set()
    for pattern in patterns:
        matches = {
            key
            for key, item in channels.items()
            if not item["is_archived"]
            and (
                str(key) == pattern
                or (
                    (not public_only or not item["invite_only"])
                    and fnmatchcase(item["name"], pattern)
                )
            )
        }
        if not matches and pattern not in missing:
            raise ValueError("zulip_channel_invalid")
        selected.update(matches)
    return selected


def _users(directory):
    match directory:
        case {"result": "success", "members": list(users)}:
            pass
        case _:
            raise ValueError("zulip_members_invalid")
    seen = set()
    eligible = set()
    for user in users:
        match user:
            case {"user_id": uid, "is_active": bool(active), "is_bot": bool(bot)} if (
                type(uid) is int and 0 < uid < 2**63 and uid not in seen
            ):
                seen.add(uid)
                if active and not bot:
                    eligible.add(uid)
            case _:
                raise ValueError("zulip_user_invalid")
    return eligible


def _readers(api, subscribed, eligible):
    match subscribed:
        case {"result": "success", "subscribers": list(ids)}:
            pass
        case _:
            raise ValueError("zulip_members_invalid")
    if any(type(uid) is not int or not 0 < uid < 2**63 for uid in ids) or len(set(ids)) != len(ids):
        raise ValueError("zulip_subscriber_invalid")
    host = urlsplit(api.origin).netloc.lower()
    return tuple(f"usr:zulip:{host}:{uid}" for uid in sorted(eligible.intersection(ids)))


def _channel(api, stream):
    channel = api.get(f"/api/v1/streams/{stream}", params={})
    match channel:
        case {
            "result": "success",
            "stream": {
                "stream_id": identity,
                "history_public_to_subscribers": bool(),
                "is_archived": bool(),
            } as item,
        } if type(identity) is int and identity == stream:
            return item
        case _:
            raise ValueError("zulip_channel_invalid")


class Zulip(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _pages = 0

    @contextmanager
    def _client(self):
        settings = self.context.settings
        credentials = f"{settings.bot_email}:{settings.api_key.reveal()}"
        auth = b64encode(credentials.encode()).decode()
        with client(settings.api_endpoint, {"Authorization": f"Basic {auth}"}) as api:
            # All channels and both walks share the request budget in include mode.
            if self.context.scope.include:
                api.pages = self._pages
            yield api
            self._pages = api.pages

    def _unread_reason(self, root: str) -> str | None:
        return self._unread_parts.get(root.split(":", 2)[1]) if root.startswith("zulip:") else None

    @contextmanager
    def _part(self, stream):
        try:
            yield
        except ValueError as error:
            # Zulip also uses 400 for an inaccessible channel ID or narrow.
            status = getattr(error, "status", None)
            key = str(stream)
            if status == 500:
                self._unread_parts.setdefault(key, "transient_failure")
            elif status in (400, 403, 404):
                self._unread_parts[key] = "not_found" if status == 404 else "forbidden"
            else:
                raise

    def _upserts(self, known, seen):
        self._known = known
        yield from super()._upserts(known, seen)

    def listing(self, cursor):
        if self.context.scope.stream_id:
            yield from super().listing(cursor)
            return
        self._known = self.context.all_revisions(_snapshot.MAX_KNOWN, ValueError("revision_limit"))
        roots = self._roots({}) | self._roots({})
        roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _selection(self, api):
        scope = self.context.scope
        channels = _catalog(api)
        # Losing a private subscription removes the channel from discovery itself.
        previous = {
            r.split(":", 2)[1] for r in self._known if r.startswith("zulip:") and ":topic:" in r
        }
        missing = previous - set(map(str, channels))
        if self.context.permissions == "fixed":
            missing &= set(scope.include or ())
        for key in missing:
            if key not in (scope.exclude or ()):
                self._unread_parts[key] = "not_found"
        wanted = _select(
            scope.include, channels, missing, public_only=self.context.permissions == "fixed"
        )
        excluded = _select(scope.exclude or (), channels, missing, public_only=False)
        if not wanted - excluded and not missing:
            raise ValueError("zulip_channel_invalid")
        return {key: channels[key] for key in sorted(wanted - excluded)}

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            if stream := self.context.scope.stream_id:
                for _, doc in _messages(api, stream):
                    yield doc
                return
            self._selected = self._selection(api)
            for stream, channel in self._selected.items():
                with self._part(stream):
                    # Publish nothing from a partial history. Check visibility again
                    # before exposing a conversation to fixed readers.
                    topics = _topics(api, stream, self.context.limits.document_max_bytes)
                    if self.context.permissions == "fixed":
                        current = _channel(api, stream)
                        if (
                            current.get("invite_only") is not channel["invite_only"]
                            or current.get("name") != channel["name"]
                            or current["is_archived"]
                        ):
                            self._unread_parts[str(stream)] = "transient_failure"
                            continue
                    for key, topic in topics.items():
                        yield topic.document(key, stream, channel["name"])

    def access(self) -> dict[str, Grant]:
        if stream := self.context.scope.stream_id:
            with self._client() as api:
                channel = _channel(api, stream)
                if not channel["history_public_to_subscribers"] or channel["is_archived"]:
                    return {}
                subscribed = api.get(f"/api/v1/streams/{stream}/members", params={})
                readers = _readers(api, subscribed, _users(api.get("/api/v1/users", params={})))
            if not readers:
                return {}
            return {
                root: Grant(revision, readers)
                for root, revision in self._access_revisions().items()
            }

        revisions = self._access_revisions()
        by_stream = {}
        with self._client() as api:
            eligible = _users(api.get("/api/v1/users", params={}))
            for stream, channel in self._selected.items():
                if (
                    not channel["history_public_to_subscribers"]
                    or str(stream) in self._unread_parts
                ):
                    continue
                with self._part(stream):
                    subscribed = api.get(f"/api/v1/streams/{stream}/members", params={})
                    by_stream[str(stream)] = _readers(api, subscribed, eligible)
        return {
            root: Grant(revision, readers)
            for root, revision in revisions.items()
            if (readers := by_stream.get(root.split(":", 2)[1]))
        }
