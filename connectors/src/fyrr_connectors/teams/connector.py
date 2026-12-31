"""Microsoft Teams channel posts and replies."""

import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from typing import Self
from urllib.parse import unquote, urlsplit

from .._graph import GUID, pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document
from ..arrow import Location, Section, Upsert
from ..config import ConfigError
from ..connector import ListingBatch
from ..local_files import _fit
from ..validate import MAX_METADATA_VALUE_BYTES
from .config import Scope, Settings


def _timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("teams_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("teams_timestamp_invalid")
    return stamp


def _card_text(node) -> Iterator[str]:
    if isinstance(node, list):
        for item in node:
            yield from _card_text(item)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key == "value" and node.get("type") == "Input.ChoiceSet":
                continue
            if key in (
                "title",
                "subtitle",
                "text",
                "summary",
                "name",
                "value",
                "label",
                "activityTitle",
                "activitySubtitle",
                "activityText",
            ) and isinstance(value, str):
                yield value
            elif key == "inlines" and isinstance(value, list):
                for inline in value:
                    if isinstance(inline, str):
                        yield inline
                    else:
                        yield from _card_text(inline)
            elif key in (
                "body",
                "items",
                "columns",
                "facts",
                "sections",
                "rows",
                "cells",
            ):
                yield from _card_text(value)
            elif key in ("actions", "buttons", "choices") and isinstance(value, list):
                for action in value:
                    if isinstance(action, dict) and isinstance(action.get("title"), str):
                        yield action["title"]
                    if isinstance(action, dict) and action.get("type") == "Action.ShowCard":
                        yield from _card_text(action.get("card"))


def _cards(item: dict) -> Iterator[str]:
    attachments = item.get("attachments", [])
    if not isinstance(attachments, list):
        yield "\0"
        return
    for attachment in attachments:
        match attachment:
            case {"contentType": str(kind), "content": str(content)} if (
                kind.startswith("application/vnd.microsoft.card.")
                or kind == "application/vnd.microsoft.teams.card.o365connector"
            ):
                try:
                    yield from _card_text(json.loads(content))
                except (ValueError, RecursionError):
                    yield "\0"


@dataclass(frozen=True)
class _Message:
    created: datetime
    modified: datetime | None
    label: str
    title: str
    body: str
    shown: set[str]
    lacking: set[str]


def _optional(value, kind):
    if value is not None and not isinstance(value, kind):
        raise ValueError("teams_message_invalid")
    return value


def _message(item: dict, scope: Scope, parent: str | None = None) -> _Message | None:
    assert scope.team_id is not None
    identity = item.get("id")
    if not isinstance(identity, str) or not identity.isascii() or not identity.isdecimal():
        raise ValueError("teams_message_invalid")
    place = _optional(item.get("channelIdentity"), dict) or {}
    team = _optional(place.get("teamId"), str)
    channel = _optional(place.get("channelId"), str)
    reply_to = _optional(item.get("replyToId"), str)
    kind = _optional(item.get("messageType"), str)
    deleted = _optional(item.get("deletedDateTime"), str)
    if (
        (team is not None and team.lower() != scope.team_id.lower())
        or channel not in (None, scope.channel_id)
        or reply_to not in (None, parent)
    ):
        raise ValueError("teams_scope_mismatch")
    if deleted is not None:
        _timestamp(deleted)
        return None
    if kind in ("systemEventMessage", "unknownFutureValue", "chatEvent", "typing"):
        return None
    if (
        item.get("@odata.type", "#microsoft.graph.chatMessage") != "#microsoft.graph.chatMessage"
        or "recipient" in item
        or item.get("policyViolation") is not None
        or item.get("chatId") is not None
    ):
        return None
    url = _optional(item.get("webUrl"), str)
    body = _optional(item.get("body"), dict) or {}
    content = _optional(body.get("content"), str) or ""
    subject = _optional(item.get("subject"), str)
    modified = _optional(item.get("lastModifiedDateTime"), str)
    created = _optional(item.get("createdDateTime"), str) or modified
    modified = modified or created
    if (
        kind not in (None, "message")
        or body.get("contentType") not in (None, "html", "text")
        or (url is not None and not url.startswith("https://teams.microsoft.com/l/message/"))
    ):
        raise ValueError("teams_message_invalid")
    if url is not None and (
        unquote(urlsplit(url).path) != f"/l/message/{scope.channel_id}/{identity}"
        or any(c.isspace() or not c.isprintable() for c in url)
        or "#" in url
        or "\\" in url
    ):
        raise ValueError("teams_scope_mismatch")
    part = "post" if parent is None else "reply"
    checks = {
        part: None not in (url, kind, modified, team, channel)
        and (parent is None or reply_to is not None)
        and item.keys() >= {"deletedDateTime", "policyViolation"},
        f"{part} text": None not in (body.get("content"), body.get("contentType")),
    }
    shown = {name for name, passed in checks.items() if passed}
    lacking = checks.keys() - shown
    if part in lacking:
        stamp = _timestamp(modified) if modified else None
        first = stamp or datetime.fromtimestamp(0, UTC)
        return _Message(first, stamp, "", f"Teams message {identity}", "\0", shown, lacking)
    match item.get("from"):
        case {"user": {"displayName": str(name)}} | {"application": {"displayName": str(name)}}:
            author = _fit(name, 256)
        case _:
            author = None
    if body.get("contentType") != "text":
        content = text(content)
    content = "\n".join(filter(None, [content, *_cards(item)]))
    if subject and subject.strip():
        content = subject.strip() + ("\n\n" + content if content else "")
    byline = f"{author or 'unknown'} · {created}"
    content = content.encode("utf-8", "replace").decode()
    title = content.strip().partition("\n")[0] or f"Teams message {identity}"
    return _Message(
        _timestamp(created),
        _timestamp(modified),
        f"{url} · {byline}",
        title,
        f"{byline}\n{content}" if content.strip() else byline,
        shown,
        lacking,
    )


@dataclass(frozen=True)
class _Thread(Document):
    sections: list[Section]
    shown: set[str]
    lacking: set[str]

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        digest = hashlib.sha256(change.source_revision.encode())
        for section in self.sections:
            digest.update(json.dumps(asdict(section)).encode())
        return replace(change, sections=self.sections, source_revision=digest.hexdigest())


def _posts(api, path: str):
    expanded = True
    top = 50

    def get_page(target, *, params):
        nonlocal expanded, top
        # A normal continuation is opaque. On overflow keep its token byte for
        # byte, changing only the page size and, as a last resort, expansion.
        if expanded:
            try:
                return api.get(target, params=params)
            except ValueError as error:
                if str(error) != "response_limit":
                    raise
        path, _, query = target.partition("?")
        keep = []
        for field in query.split("&"):
            key, _, value = field.partition("=")
            if unquote(key) == "$top":
                if not re.fullmatch(r"[1-9][0-9]?", unquote(value)):
                    raise ValueError("graph_next_link_invalid")
                top = min(50, int(unquote(value)))
            elif field and unquote(key) != "$expand":
                keep.append(field)
        target = path + ("?" + "&".join(keep) if keep else "")
        # Resume expansion after a post whose replies had to be read separately.
        top = top // 2 if expanded else 50
        while top:
            try:
                expanded = True
                return api.get(target, params={"$top": str(top), "$expand": "replies"})
            except ValueError as error:
                if str(error) != "response_limit":
                    raise
                top //= 2
        expanded = False
        return api.get(target, params={"$top": "1"})

    # A repeated tombstone can mask a missing live post in the reported count.
    seen = set()
    for post in pages(
        api,
        path,
        params={"$top": "50", "$expand": "replies"},
        get_page=get_page,
        entry_limit_error=ValueError("document_limit"),
    ):
        identity = post.get("id")
        if not isinstance(identity, str) or identity in seen:
            raise ValueError("teams_message_invalid")
        seen.add(identity)
        yield post, expanded


def _thread(api, path, scope: Scope, post: dict, expanded: bool, limit: int) -> _Thread | None:
    first = _message(post, scope)
    if first is None:
        return None
    parent = post["id"]
    page = None
    if expanded and "replies" in post:
        page = {"value": post["replies"]}
        for key in ("@odata.nextLink", "@odata.count", "@odata.deltaLink"):
            if "replies" + key in post:
                page[key] = post["replies" + key]
    messages = [first]
    shown, lacking = first.shown, first.lacking
    modified = first.modified
    size = len(first.body.encode())
    seen = set()
    for reply in pages(api, f"{path}/{parent}/replies", first=page, params={"$top": "50"}):
        message = _message(reply, scope, parent)
        if reply["id"] in seen:
            raise ValueError("teams_message_invalid")
        seen.add(reply["id"])
        if message:
            shown = shown | message.shown
            lacking = lacking | message.lacking
            modified = max(filter(None, (modified, message.modified)), default=None)
            size += len(message.body.encode())
            if size <= limit:
                messages.append(message)
    messages[1:] = sorted(messages[1:], key=lambda m: (m.created, m.label))
    sections = []
    for index, message in enumerate(messages):
        if (
            size > limit
            or "\0" in message.body
            or len(message.label.encode()) > MAX_METADATA_VALUE_BYTES
        ):
            sections = [Section(text="\0")]
            break
        sections.append(
            Section(
                text=message.body,
                location=Location(kind="message", label=message.label, index=index),
            )
        )
    assert scope.team_id is not None
    channel = scope.channel_id
    root = f"teams:{scope.team_id.lower()}:{channel}:{parent}"
    return _Thread(
        root_id=root,
        source_type="teams-message",
        source_uri=post.get("webUrl") or root,
        title=first.title,
        text="",
        sections=sections,
        shown=shown,
        lacking=lacking,
        project=channel,
        updated_at=modified,
    )


def _full_member(roles) -> bool:
    # Microsoft documents no role for a basic member. An older example shows "Member".
    match roles:
        case []:
            return True
        case [str(role)]:
            return role.lower() in ("member", "owner")
    return False


class Teams(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        super().__init__(context)
        self._empty_channels: set[str] = set()
        if context.scope.teams and context.permissions != "fixed":
            raise ConfigError("scope.teams", 'requires permissions = "fixed"')
        if context.scope.channel_id is None and context.permissions != "fixed":
            raise ConfigError("scope.channel_id", 'required with permissions = "sync"')

    def _teams(self, api) -> list[str]:
        scope = self.context.scope
        if scope.team_id is not None:
            return [scope.team_id.lower()]
        assert scope.teams
        # The shared pager checks counts below /teams/, but not on /teams itself.
        expected = 0

        def get_page(target, *, params):
            nonlocal expected
            data = api.get(target, params=params)
            if isinstance(data, dict) and "@odata.count" in data:
                count = data["@odata.count"]
                values = data.get("value")
                if type(count) is not int or not isinstance(values, list) or count < len(values):
                    raise ValueError("graph_response_invalid")
                expected = max(expected, count)
            return data

        excluded = scope.exclude or ()
        # Only * is a wildcard. Quote fnmatch's other metacharacters once per selector.
        patterns = {p: p.replace("[", "[[]").replace("?", "[?]") for p in scope.teams + excluded}
        unmatched = set(patterns)
        selected = []
        seen = set()
        for item in pages(
            api, "/v1.0/teams", params={"$select": "id,displayName,visibility"}, get_page=get_page
        ):
            team, name = item.get("id"), item.get("displayName")
            if (
                not isinstance(team, str)
                or not re.fullmatch(GUID, team)
                or team.lower() in seen
                or not isinstance(name, str)
                or not name.strip()
            ):
                raise ValueError("graph_response_invalid")
            seen.add(team.lower())
            matches = {p for p, pattern in patterns.items() if fnmatchcase(name, pattern)}
            unmatched -= matches
            visibility = item.get("visibility")
            if (
                matches
                and matches.isdisjoint(excluded)
                and isinstance(visibility, str)
                and visibility.lower() == "public"
            ):
                selected.append(team.lower())
        if len(seen) < expected:
            raise ValueError("graph_response_invalid")
        if unmatched:
            raise ValueError("teams_scope_mismatch")
        return selected

    @contextmanager
    def _part(self, key: str) -> Iterator[None]:
        try:
            yield
        except ValueError as error:
            reasons = {403: "forbidden", 404: "not_found", 500: "transient_failure"}
            reason = reasons.get(getattr(error, "status", 0))
            if not self.context.scope.teams or reason is None:
                raise
            self._unread_parts[key] = reason

    def _unread_reason(self, root: str) -> str | None:
        # A channel ID contains a colon. Only the last colon separates the post.
        channel = root.rpartition(":")[0]
        team = root.removeprefix("teams:").partition(":")[0]
        return self._unread_parts.get(channel) or self._unread_parts.get(team)

    def _protect_empty(self, known: dict[str, str]) -> None:
        # A newly created channel can legitimately have no posts.
        if not self._empty_channels:
            return
        for root in known:
            channel = root.rpartition(":")[0]
            if channel in self._empty_channels:
                self._unread_parts.setdefault(channel, "transient_failure")

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        confirmed = super()._confirm_roots(known, missing)
        self._protect_empty(known)
        return confirmed

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if not self.context.scope.teams:
            yield from super().listing(cursor)
            return
        roots = self._roots({}) | self._roots({})
        if self._unread_parts or self._empty_channels:
            known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            self._protect_empty(known)
            roots.update(root for root in known if self._unread_reason(root))
        complete = self.context.next_revisions is not None or not (
            self._unread_parts or self._empty_channels
        )
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _channels(self, api, team: str, path: str):
        scope = self.context.scope
        if scope.channel_id is not None:
            yield scope
            return
        seen = set()
        found = False
        typed = False
        for item in pages(api, path, params={"$select": "id,membershipType"}):
            channel = item.get("id")
            kind = item.get("membershipType")
            if (
                not isinstance(channel, str)
                or not channel
                or channel in seen
                or kind
                not in (None, "standard", "private", "shared", "unTyped", "unknownFutureValue")
            ):
                raise ValueError("teams_channel_invalid")
            seen.add(channel)
            typed |= kind is not None
            if kind == "standard":
                found = True
                yield Scope.parse({"team_id": team, "channel_id": channel})
        if not found and not scope.teams:
            raise ValueError("teams_channel_invalid")
        if not typed:
            self._unread_parts[team] = "transient_failure"

    def _threads(self, api, team: str) -> Iterator[_Thread]:
        base = f"/v1.0/teams/{team}/channels"
        with self._part(team):
            for scope in self._channels(api, team, base):
                path = f"{base}/{scope.channel_id}/messages"
                key = f"teams:{team}:{scope.channel_id}"
                with self._part(key):
                    empty = True
                    for post, expanded in _posts(api, path):
                        empty = False
                        thread = _thread(
                            api, path, scope, post, expanded, self.context.limits.document_max_bytes
                        )
                        if thread is not None:
                            yield thread
                    if empty and self.context.scope.teams:
                        self._empty_channels.add(key)

    def documents(self) -> Iterator[Document]:
        waiting: list[_Thread] = []
        shown: set[str] = set()
        with self._client() as api:
            for team in self._teams(api):
                for thread in self._threads(api, team):
                    if thread.shown - shown:
                        shown |= thread.shown
                        yield from [t for t in waiting if t.lacking <= shown]
                        waiting = [t for t in waiting if not t.lacking <= shown]
                    if thread.lacking <= shown:
                        yield thread
                    else:
                        waiting.append(thread)
        if waiting and not hasattr(self, "_known"):
            raise ValueError("teams_message_invalid")
        yield from waiting

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._known = self._known
        scope = self.context.scope
        assert scope.team_id is not None
        path = f"/v1.0/teams/{scope.team_id.lower()}/channels/{scope.channel_id}"
        with delegate._client() as api:
            # An enabled account can still be a guest in the hosting tenant.
            me = api.get("/v1.0/me", params={"$select": "id,userType"})
            if (
                not isinstance(me, dict)
                or "error" in me
                or me.get("id") != profile.user_id
                or me.get("userType") != "Member"
            ):
                raise ValueError("teams_user_invalid")
            channel = api.get(path, params={"$select": "id,tenantId,membershipType"})
            if (
                not isinstance(channel, dict)
                or "error" in channel
                or channel.get("id") != self.context.scope.channel_id
                or channel.get("membershipType") not in ("standard", "private", "shared")
                or not isinstance(tenant := channel.get("tenantId"), str)
                or not re.fullmatch(r"[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", tenant)
            ):
                raise ValueError("teams_channel_invalid")
            # A team roster cannot establish private or shared channel membership.
            found = False
            for member in pages(api, path + "/allMembers"):
                if member.get("userId") != profile.user_id:
                    continue
                if (
                    found
                    or member.get("@odata.type") != "#microsoft.graph.aadUserConversationMember"
                    or member.get("tenantId") != tenant
                    or not _full_member(member.get("roles"))
                    or "@microsoft.graph.originalSourceMembershipUrl" in member
                    # A history start can be set only in a chat. Year 1 means all of it.
                    or member.get("visibleHistoryStartDateTime")
                    not in (None, "0001-01-01T00:00:00Z")
                ):
                    raise ValueError("teams_member_invalid")
                found = True
            if not found:
                raise ValueError("teams_member_missing")
        return delegate
