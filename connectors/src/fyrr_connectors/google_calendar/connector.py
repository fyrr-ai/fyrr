"""Non-private events from one Google calendar."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import date, datetime
from ipaddress import IPv4Address, IPv6Address
from urllib.parse import quote, unquote, urlsplit

import idna

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from ..arrow import Upsert
from ..config import ConfigError
from ..validate import MAX_URI_BYTES, check_text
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


def _event(item: dict, calendar: str, url: str) -> Document | None:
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
        f"google-calendar:{calendar}:{identity}",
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

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        # Google can give each account a different link to the same event.
        personal = self._delegate(profile)._access_revisions()
        return {
            root
            for root, revision in personal.items()
            if root in current and revision.partition(":")[0] == current[root].partition(":")[0]
        }

    def documents(self) -> Iterator[Document]:
        calendar = self.context.scope.calendar_id
        path = f"/calendar/v3/calendars/{quote(calendar, safe='')}/events"
        params = {"eventTypes": "default", "singleEvents": "false", "showDeleted": "false"}
        tokens: set[str] = set()
        events: set[str] = set()
        token = self.context.settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Google Calendar token")
        auth = {"Authorization": f"Bearer {token}"}
        with client(self.context.settings.api_endpoint, auth, quota=self.context) as api:
            while True:
                page, headers = api.get_with_headers(path, params=params)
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
                        or len(events) >= MAX_ENTRIES
                    ):
                        raise ValueError("google_calendar_event_invalid")
                    events.add(identity)
                    event = _event(item, calendar, api.origin + path)
                    if event is not None:
                        yield event
                if "nextSyncToken" in page:
                    return
                tokens.add(following)
                params["pageToken"] = following
