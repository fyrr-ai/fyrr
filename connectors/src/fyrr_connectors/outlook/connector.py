"""Outlook messages in one visible folder."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from urllib.parse import quote, urlsplit

from .. import _mail
from .._files import require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot, TokenSettings
from .._html import text
from .._mail_attachments import AttachmentSnapshot, MailDocument
from .._snapshot import MAX_KNOWN, Document
from ..arrow import Upsert
from ..config import ConfigError
from .attachments import attach
from .config import MAIL_ID, Scope, Settings

_PREFER = 'IdType="ImmutableId", outlook.body-content-type="text"'
# PidTagSensitivity, PidTagAttributeHidden, PidTagMessageClass and PidLidPrivate.
# Every message must have a class, so a message without flags still gets a collection.
# It is not at an end of the filter: a scan must stop if Graph applies only the first
# or the last condition.
_SENSITIVITY = "Integer 0x0036"
_HIDDEN = "Boolean 0x10F4"
_CLASS = "String 0x001A"
_PRIVATE = "Boolean {00062008-0000-0000-C000-000000000046} Id 0x8506"
_PARAMS = {
    "$select": "id,parentFolderId,isDraft,changeKey,subject,body,webLink,"
    "from,toRecipients,ccRecipients,sentDateTime,receivedDateTime",
    "$expand": "singleValueExtendedProperties($filter="
    f"id eq '{_SENSITIVITY}' or id eq '{_HIDDEN}' or id eq '{_CLASS}' or id eq '{_PRIVATE}')",
    "$top": "25",
}


@dataclass(frozen=True)
class _Message(MailDocument):
    change_key: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        row = super().upsert(readers, limit)
        revision = hashlib.sha256((row.source_revision + self.change_key).encode()).hexdigest()
        return replace(row, source_revision=revision)


def _visible(item: dict) -> tuple[bool | None, bool]:
    if not isinstance(item.get("isDraft"), bool | None):
        raise ValueError("outlook_draft_invalid")
    if item.get("isDraft"):
        return False, False
    if "singleValueExtendedProperties" not in item:
        return None, False
    props = item["singleValueExtendedProperties"]
    if not isinstance(props, list) or "singleValueExtendedProperties@odata.nextLink" in item:
        raise ValueError("outlook_visibility_invalid")
    # An unset extended property has no entry in the expanded collection, but
    # PidTagMessageClass must be present to prove the filter was evaluated.
    visible = True
    unknown = None in (item.get("isDraft"), item.get("parentFolderId"))
    has_class = False
    for prop in props:
        if not isinstance(prop, dict) or "error" in prop:
            raise ValueError("outlook_visibility_invalid")
        if None in (prop.get("id"), prop.get("value")):
            unknown = True
            continue
        match prop:
            case {"id": str(key), "value": str(value)}:
                key, value = key.lower(), value.lower()
            case _:
                raise ValueError("outlook_visibility_invalid")
        if key in (_CLASS.lower(), "string 0x1a"):
            if not value.strip():
                raise ValueError("outlook_visibility_invalid")
            has_class = True
        elif key in (_SENSITIVITY.lower(), "integer 0x36") and value in ("0", "1", "2", "3"):
            visible &= value == "0"
        elif key in (_HIDDEN.lower(), _PRIVATE.lower()) and value in ("true", "false"):
            visible &= value == "false"
        else:
            raise ValueError("outlook_visibility_invalid")
    if not has_class and not unknown:
        raise ValueError("outlook_visibility_invalid")
    return None if visible and unknown else visible, not unknown


def _timestamp(raw: str) -> datetime:
    if not re.search(r"(?:Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])$", raw):
        raise ValueError
    return datetime.fromisoformat(raw)


def _header(item: dict, name: str) -> _mail.Header:
    if name == "Date":
        sent = item.get("sentDateTime")
        return _timestamp(sent) if isinstance(sent, str) else None
    recipients = [item.get("from")] if name == "From" else item.get(name.lower() + "Recipients", [])
    if not isinstance(recipients, list) or len(recipients) > _mail.MAX_MAILBOXES:
        return None
    people = []
    for recipient in recipients:
        match recipient:
            case {"emailAddress": {"address": str(address)} as person}:
                display = person.get("name")
                if isinstance(display, str | None) and (
                    parsed := _mail.mailbox(address, display or "")
                ):
                    people.append(parsed)
    return people


def _optional(value, kind):
    if value is not None and not isinstance(value, kind):
        raise ValueError("outlook_message_invalid")
    return value


def _message(item: dict, mailbox: str) -> _Message:
    key = _optional(item.get("changeKey"), str)
    link = _optional(item.get("webLink"), str)
    subject = _optional(item.get("subject"), str)
    received = _optional(item.get("receivedDateTime"), str)
    body = _optional(item.get("body"), dict) or {}
    content = _optional(body.get("content"), str)
    kind = body.get("contentType")
    if kind not in (None, "text", "html") or (key is not None and not key.strip()):
        raise ValueError("outlook_message_invalid")
    if link is not None:
        url = urlsplit(link)
        if url.scheme != "https" or not url.hostname or url.username is not None:
            raise ValueError("outlook_message_invalid")
    updated = None
    if received is not None:
        try:
            updated = _timestamp(received)
        except ValueError:
            raise ValueError("outlook_timestamp_invalid") from None
        if updated.tzinfo is None:
            raise ValueError("outlook_timestamp_invalid")
    root = f"outlook:{mailbox}:{item['id']}"
    header = partial(_header, item)
    unreadable = content is not None and kind is None
    if key is None or link is None or updated is None or unreadable:
        content = "\0"
    elif content is None:
        content = "\n".join(_mail.headers(header))
    else:
        content = _mail.render(text(content) if kind == "html" else content, header)
    return _Message(
        change_key=key or "",
        root_id=root,
        source_type="outlook-message",
        source_uri=link or root,
        title=subject if subject and subject.strip() else "(No subject)",
        text=content,
        updated_at=updated,
    )


class Outlook(AttachmentSnapshot[TokenSettings, Scope], GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        team = bool(context.scope.group_id)
        if team and (not context.settings.app or context.permissions != "sync"):
            raise ConfigError("scope.group_id", "team mail requires app and sync")
        super().__init__(context, team_mail=team)

    def _team(self, api):
        from .team import Team

        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        return Team(self, api, self._known)

    def _confirmed_access(self):
        if not self.context.scope.group_id:
            return super()._confirmed_access()
        with self._client(Prefer=_PREFER) as api:
            return self._team(api).access()

    def listing(self, cursor):
        if not self.context.scope.group_id:
            yield from super().listing(cursor)
            return
        with self._client(Prefer=_PREFER) as api:
            team = self._team(api)
            roots = team.roots() | team.roots()
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)

    def content(self, cursor):
        if not self.context.scope.group_id:
            yield from super().content(cursor)
            return
        with self._client(Prefer=_PREFER) as api:
            yield from self._team(api).content(cursor)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        assert scope.mailbox_id
        mailbox = scope.mailbox_id.lower()
        path = f"/v1.0/users/{mailbox}/mailFolders/{quote(scope.folder_id, safe='')}"
        params = _PARAMS
        if scope.include_attachments:
            require_documents()
            params = _PARAMS | {"$select": _PARAMS["$select"] + ",hasAttachments"}
        with self._client(Prefer=_PREFER) as api:
            folder = api.get(path, params={"$select": "id,isHidden"})
            if (
                not isinstance(folder, dict)
                or "error" in folder
                or folder.get("id") != scope.folder_id
                or not isinstance(folder.get("isHidden"), bool)
            ):
                raise ValueError("outlook_folder_invalid")
            if folder["isHidden"]:
                return
            proven = unclear = False
            textless: list[Document] | None = []
            for item in pages(
                api,
                path + "/messages",
                params=params,
                entry_limit_error=ValueError("document_limit"),
            ):
                identity = item.get("id")
                if (
                    item.keys() & {"error", "@removed"}
                    or not isinstance(identity, str)
                    or not re.fullmatch(MAIL_ID, identity)
                ):
                    raise ValueError("outlook_message_invalid")
                if item.get("parentFolderId") not in (None, scope.folder_id):
                    raise ValueError("outlook_folder_mismatch")
                visible, complete = _visible(item)
                unclear = unclear or visible is None
                proven = proven or complete
                body = item.get("body")
                if (
                    textless is not None
                    and isinstance(body, dict)
                    and body.get("content") is not None
                ):
                    yield from textless
                    textless = None
                if not visible:
                    continue
                message = _message(item, mailbox)
                if (
                    scope.include_attachments
                    and _optional(item.get("hasAttachments"), bool) is not False
                ):
                    # Reconciliation needs only IDs. Read files on content and proof passes.
                    message = replace(message, attach=partial(attach, api, path, item))
                if textless is None:
                    yield message
                else:
                    textless.append(message)
            if unclear and not proven:
                raise ValueError("outlook_visibility_invalid")
            if textless:
                raise ValueError("outlook_message_invalid")
