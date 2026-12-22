"""Non-private events from one Google calendar."""

import re
from collections.abc import Iterator
from datetime import date, datetime
from urllib.parse import quote

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings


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
    return Document(
        f"google-calendar:{calendar}:{identity}",
        "google-calendar-event",
        f"{url}/{identity}",
        title or "(Untitled event)",
        "\n".join(filter(None, (f"{start} - {end}", location, details))),
        project=calendar,
        status=status,
        updated_at=updated,
    )


class GoogleCalendar(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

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
