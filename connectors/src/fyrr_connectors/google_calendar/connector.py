"""Non-private events from a shared calendar or Workspace members' primary calendars."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from ipaddress import IPv4Address, IPv6Address
from urllib.parse import quote, unquote, urlsplit
from uuid import uuid4

import idna

from .. import _http
from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from ..arrow import Upsert
from ..config import ConfigError
from ..connector import PrincipalBatch, SyncKind
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, check_text
from .config import Scope, Settings


@dataclass(frozen=True)
class _Event(Document):
    link: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Keep the API identity in the content digest. Only the primary's browser
        # link belongs in the published metadata and the full indexed revision.
        row = super().upsert(readers, limit)
        revision = row.source_revision + ":" + hashlib.sha256(self.link.encode()).hexdigest()
        return replace(
            row, source_revision=revision, metadata=replace(row.metadata, source_uri=self.link)
        )


def _link(value, fallback: str) -> str:
    try:
        check_text("htmlLink", value, MAX_URI_BYTES)
        url = urlsplit(value)
        if (
            url.scheme not in ("https", "http")
            or not url.hostname
            or url.username is not None
            or url.port == 0
            or re.search(r"[\s\\]|%(?![0-9a-fA-F]{2})", value)
        ):
            return fallback
        if url.netloc.startswith("["):
            if IPv6Address(url.hostname).scope_id is not None:
                return fallback
        else:
            host = idna.encode(unquote(url.hostname, errors="strict"), uts46=True).removesuffix(
                b"."
            )
            if re.fullmatch(rb"[0-9]+|0[xX][0-9a-fA-F]*", host.rsplit(b".", 1)[-1]):
                IPv4Address(host.decode())
        return value
    except ValueError:
        return fallback


def _when(value: dict) -> str:
    match value:
        case {"date": str(day)} if "dateTime" not in value:
            return date.fromisoformat(day).isoformat()
        case {"dateTime": str(timestamp)} if "date" not in value:
            if datetime.fromisoformat(timestamp).tzinfo is not None:
                return timestamp
    raise ValueError("google_calendar_time_invalid")


def _event(item: dict, calendar: str, url: str, uid: str | None = None) -> Document | None:
    status = item.get("status")
    visibility = item.get("visibility", "default")
    if (
        status == "cancelled"
        or visibility in ("private", "confidential")
        or item.get("privateCopy") is True
    ):
        return None
    try:
        title = item.get("summary", "").strip()
        details = text(item.get("description", ""))
        location = item.get("location", "").strip()
        rules = entries(item.get("recurrence", []), ValueError(), str)
        rules = sorted(rules, key=lambda rule: not rule.startswith("RRULE:"))
        repeats = "\n".join(rule.removeprefix("RRULE:") for rule in rules)
        if repeats:
            repeats = "Repeats: " + repeats
        updated = datetime.fromisoformat(item["updated"])
        start, end = _when(item["start"]), _when(item["end"])
        if (
            status not in ("confirmed", "tentative")
            or visibility not in ("default", "public")
            or item.get("eventType", "default") != "default"
            or item.get("privateCopy", False) is not False
            or item.keys() & {"error", "errors"}
            or updated.tzinfo is None
        ):
            raise ValueError
    except (AttributeError, TypeError, KeyError, ValueError):
        raise ValueError("google_calendar_event_invalid") from None
    identity = item["id"]
    uri = f"{url}/{identity}"
    return _Event(
        f"google-calendar:{uid or calendar}:{identity}",
        "google-calendar-event",
        uri,
        title or "(Untitled event)",
        "\n".join(filter(None, (f"{start} - {end}", repeats, location, details))),
        link=_link(item.get("htmlLink"), uri),
        project=calendar,
        status=status,
        updated_at=updated,
    )


class GoogleCalendar(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        super().__init__(context)
        if context.scope.group:
            if context.permissions != "sync":
                raise ConfigError("permissions", "a calendar group requires sync")
            if not context.settings.service_account or context.settings.profiles:
                raise ConfigError(
                    "settings", "a calendar group requires service_account without profiles"
                )

    @cached_property
    def _client(self):
        return self.context.settings.sessions("calendar.events.readonly", quota=self.context)

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        # Google can give each account a different link to the same event.
        personal = self._delegate(profile)._access_revisions()
        return {
            root
            for root, revision in personal.items()
            if root in current and revision.partition(":")[0] == current[root].partition(":")[0]
        }

    @cached_property
    def _accounts(self) -> dict[str, str]:
        from ..gmail.team import group_members

        key, scope = self.context.settings.service_account, self.context.scope
        assert key and scope.group and scope.admin
        accounts, self._pages = group_members(
            key, scope.group, scope.admin, prefix="google_calendar"
        )
        self._sessions: dict = {}
        cutoff = datetime.now(UTC) - timedelta(days=scope.since_days or 90)
        self._since = cutoff.isoformat(timespec="seconds")
        return accounts

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 2)[1])
            if root.startswith("google-calendar:")
            else None
        )

    def _owner(self, uid: str) -> str:
        return f"google-calendar:{self.context.source_id}:{uid}"

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        if not self.context.scope.group:
            yield from super().members(cursor)
            return
        # Directory alone establishes membership, even for an empty calendar.
        snapshot = uuid4().hex
        yield from self.split_batches(
            SyncKind.MEMBERS,
            cursor,
            self._member_users(sorted(self._owner(uid) for uid in self._accounts)),
            lambda rows, part, last: PrincipalBatch(
                snapshot_id=snapshot, part=part, last=last, users=rows, cursor=snapshot
            ),
        )

    def _confirmed_access(self) -> tuple[set[str], dict[str, Grant]]:
        if not self.context.scope.group:
            return super()._confirmed_access()
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        owners = {uid: f"usr:{self._owner(uid)}" for uid in self._accounts}
        first, second = self._access_revisions(), self._access_revisions()
        # A refusal later in either walk invalidates every page for that owner.
        return set(owners.values()), {
            root: Grant(revision, (owners[root.split(":", 2)[1]],))
            for root, revision in self._known.items()
            if first.get(root) == second.get(root) == revision and not self._unread_reason(root)
        }

    def documents(self) -> Iterator[Document]:
        self._event_count = 0
        if calendar := self.context.scope.calendar_id:
            yield from self._events(self._client, calendar)
            return
        for uid, account in self._accounts.items():
            # A second walk cannot prove access or deletion after a failed first walk.
            if uid in self._unread_parts:
                continue
            try:
                if uid not in self._sessions:
                    self._sessions[uid] = self.context.settings.sessions(
                        "calendar.events.readonly", subject=account
                    )
                # A later page can invalidate the whole calendar, including earlier edits.
                yield from list(self._events(self._sessions[uid], account, uid))
            except (ValueError, _http.ApiError, RecursionError) as error:
                if str(error) in ("request_limit", "document_limit"):
                    raise
                status = getattr(error, "status", None)
                if status == 403 and not getattr(error, "transient", False):
                    self._unread_parts[uid] = "forbidden"
                elif status == 404:
                    self._unread_parts[uid] = "not_found"
                else:
                    self._unread_parts.setdefault(uid, "unreadable")

    def _events(self, session, calendar: str, uid: str | None = None) -> Iterator[Document]:
        path = f"/calendar/v3/calendars/{quote(calendar, safe='')}/events"
        params = {"eventTypes": "default", "singleEvents": "false", "showDeleted": "false"}
        if uid:
            params["timeMin"] = self._since
        request_path = "/calendar/v3/calendars/primary/events" if uid else path
        tokens: set[str] = set()
        events: set[str] = set()
        with session() as api:
            if uid:
                api.pages = self._pages
            while True:
                try:
                    page, headers = api.get_with_headers(request_path, params=params)
                finally:
                    if uid:
                        self._pages = api.pages
                error = ValueError("google_calendar_page_invalid")
                if (
                    not isinstance(page, dict)
                    or "Link" in headers
                    or page.keys() & {"error", "errors", "partial", "truncated"}
                    or page.get("kind") != "calendar#events"
                    or page.get("accessRole")
                    not in ("reader", "writerWithoutPrivateAccess", "writer", "owner")
                    or ("nextPageToken" in page) == ("nextSyncToken" in page)
                ):
                    raise error
                following = page.get("nextPageToken", page.get("nextSyncToken"))
                if (
                    not isinstance(following, str)
                    or not following
                    or not following.isascii()
                    or not following.isprintable()
                    or " " in following
                    or following in tokens
                    or len(following) > 4096
                ):
                    raise error
                for item in entries(page.get("items"), error):
                    # Count hidden events too. Conflicting copies cannot prove visibility.
                    identity = item.get("id")
                    if (
                        not isinstance(identity, str)
                        or not re.fullmatch(r"[A-Za-z0-9_-]{1,1024}", identity)
                        or identity in events
                    ):
                        raise ValueError("google_calendar_event_invalid")
                    self._event_count += 1
                    if self._event_count > MAX_ENTRIES:
                        raise ValueError("document_limit")
                    events.add(identity)
                    event = _event(item, calendar, api.origin + path, uid)
                    if event is not None:
                        if uid:
                            # The shared scan checks these after the event leaves this calendar.
                            check_text("root_id", event.root_id, MAX_ID_BYTES)
                            event._metadata()
                        yield event
                if "nextSyncToken" in page:
                    return
                tokens.add(following)
                params["pageToken"] = following
