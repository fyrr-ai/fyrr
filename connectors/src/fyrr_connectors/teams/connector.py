"""Microsoft Teams channel posts and replies."""

import re
from collections.abc import Iterator
from datetime import datetime
from typing import Self
from urllib.parse import unquote, urlsplit

from .._graph import pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings


def _timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("teams_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("teams_timestamp_invalid")
    return stamp


def _message(item: dict, scope: Scope, parent: str | None = None) -> Document | None:
    match item:
        case {
            "id": str(identity),
            "channelIdentity": {"teamId": str(team), "channelId": str(channel)},
            "replyToId": reply_to,
            "messageType": str(kind),
            "deletedDateTime": (str() | None) as deleted,
        } if identity.isascii() and identity.isdecimal():
            pass
        case _:
            raise ValueError("teams_message_invalid")
    team = team.lower()
    if team != scope.team_id.lower() or channel != scope.channel_id or reply_to != parent:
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
    match item:
        case {
            "messageType": "message",
            "webUrl": str(url),
            "lastModifiedDateTime": str(modified),
            "body": {"contentType": ("html" | "text") as format_, "content": str(body)},
        } if url.startswith("https://teams.microsoft.com/l/message/"):
            pass
        case _:
            raise ValueError("teams_message_invalid")
    if unquote(urlsplit(url).path) != f"/l/message/{channel}/{identity}":
        raise ValueError("teams_scope_mismatch")
    subject = item.get("subject")
    if not isinstance(subject, str | None):
        raise ValueError("teams_message_invalid")
    # Graph only guarantees reply IDs are unique within their parent thread.
    key = f"{parent}:{identity}" if parent else identity
    return Document(
        root_id=f"teams:{team}:{channel}:{key}",
        source_type="teams-message",
        source_uri=url,
        title=(subject or "").strip() or f"Teams message {identity}",
        text=text(body) if format_ == "html" else body,
        project=channel,
        updated_at=_timestamp(modified),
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

    def _channel(self) -> str:
        scope = self.context.scope
        return f"/v1.0/teams/{scope.team_id.lower()}/channels/{scope.channel_id}"

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        path = self._channel() + "/messages"
        with client(settings.api_endpoint, settings.headers()) as api:
            for post in pages(api, path, params={"$top": "50"}):
                document = _message(post, scope)
                if document is None:
                    continue
                yield document
                parent = post["id"]
                replies = f"{path}/{parent}/replies"
                for reply in pages(api, replies, params={"$top": "50"}):
                    if response := _message(reply, scope, parent):
                        yield response

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        settings = delegate.context.settings
        path = self._channel()
        with client(settings.api_endpoint, settings.headers()) as api:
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
