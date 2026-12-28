"""Normal, published occurrences in one delegated Graph calendar view."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import quote, urlsplit

from .._graph import pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._snapshot import Document
from ..arrow import Upsert
from ..validate import MAX_ID_BYTES, check_text
from .config import Scope, Settings

_PREFER = 'IdType="ImmutableId", outlook.timezone="UTC", outlook.body-content-type="text"'
_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,7})?")


@dataclass(frozen=True)
class _Event(Document):
    change_key: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        row = super().upsert(readers, limit)
        # A new event version needs fresh proof even if the rendered text is unchanged.
        # Republish even timed events without a location once on upgrade.
        revision = hashlib.sha256(
            ("v2:" + row.source_revision + self.change_key).encode()
        ).hexdigest()
        return replace(row, source_revision=revision)


def _optional(value, kind):
    if value is not None and not isinstance(value, kind):
        raise ValueError("outlook_calendar_event_invalid")
    return value


def _utc(value) -> str | None:
    value = _optional(value, dict) or {}
    timestamp, zone = value.get("dateTime"), value.get("timeZone")
    if timestamp is None or zone is None:
        return None
    if zone == "UTC" and isinstance(timestamp, str) and _TIME.fullmatch(timestamp):
        try:
            datetime.fromisoformat(timestamp)
        except ValueError:
            pass
        else:
            # Compare normalized UTC strings to retain Graph's seventh fractional digit.
            return timestamp.rstrip("0").rstrip(".") if "." in timestamp else timestamp
    raise ValueError("outlook_calendar_time_invalid")


def _event(item: dict, scope: Scope, start: str, end: str) -> Document | None:
    key = _optional(item.get("changeKey"), str)
    link = _optional(item.get("webLink"), str)
    subject = _optional(item.get("subject"), str)
    all_day = _optional(item.get("isAllDay"), bool)
    body = _optional(item.get("body"), dict) or {}
    content = _optional(body.get("content"), str) or ""
    location = _optional(item.get("location"), dict) or {}
    place = _optional(location.get("displayName"), str) or ""
    if body.get("contentType") not in (None, "text", "html"):
        raise ValueError("outlook_calendar_event_invalid")
    if key is not None:
        check_text("changeKey", key, MAX_ID_BYTES)
    if link is not None:
        url = urlsplit(link)
        if url.scheme != "https" or not url.hostname or url.username is not None:
            raise ValueError("outlook_calendar_link_invalid")
    first = _utc(item.get("start"))
    last = _utc(item.get("end"))
    root = f"outlook-calendar:{scope.owner_id}:{scope.calendar_id}:{item['id']}"
    if first and last:
        if last < first:
            raise ValueError("outlook_calendar_range_invalid")
        # Graph selects an all-day event by the calendar's time zone but shows it at midnight UTC,
        # so one on the day before or after the window can be listed.
        if first >= end or (last <= start and first < start):
            return None
    span = "\0"
    if first and last and key and link:
        span = f"{first}Z to {last}Z"
        if all_day:
            span += "\nAll day"
        if place.strip():
            span += "\n" + place.strip()
        if content := text(content) if body.get("contentType") == "html" else content:
            span += "\n\n" + content
    return _Event(
        change_key=key or "",
        root_id=root,
        source_type="outlook-calendar-event",
        source_uri=link or root,
        title=subject if subject and subject.strip() else "(No subject)",
        text=span,
        project=scope.calendar_id,
    )


class OutlookCalendar(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        # /me would switch mailboxes with each delegated token.
        calendar = quote(scope.calendar_id, safe="")
        path = f"/v1.0/users/{scope.owner_id}/calendars/{calendar}/calendarView"
        start = scope.start_date + "T00:00:00"
        end = scope.end_date + "T00:00:00"
        params = {
            "startDateTime": start + "Z",
            "endDateTime": end + "Z",
            "$select": "id,changeKey,type,isCancelled,isDraft,sensitivity,"
            "subject,start,end,body,webLink,location,isAllDay",
            "$top": "25",
        }
        seen: set[str] = set()
        proven = unclear = False
        textless: list[Document] | None = []
        with self._client(Prefer=_PREFER) as api:
            for item in pages(
                api, path, params=params, entry_limit_error=ValueError("document_limit")
            ):
                identity, label = item.get("id"), item.get("sensitivity")
                flags = item.get("isCancelled"), item.get("isDraft")
                if (
                    not isinstance(identity, str)
                    or item.keys() & {"error", "@removed"}
                    or item.get("type") not in (None, "singleInstance", "occurrence", "exception")
                    or label not in (None, "normal", "personal", "private", "confidential")
                    or not all(flag is None or isinstance(flag, bool) for flag in flags)
                ):
                    raise ValueError("outlook_calendar_visibility_invalid")
                check_text("id", identity, MAX_ID_BYTES)
                # Even a hidden duplicate can contradict a previous page.
                if identity in seen:
                    raise ValueError("outlook_calendar_listing_invalid")
                seen.add(identity)
                known = None not in (*flags, label)
                proven = proven or known
                unclear = unclear or not known
                body = item.get("body")
                if (
                    textless is not None
                    and isinstance(body, dict)
                    and body.get("content") is not None
                ):
                    yield from textless
                    textless = None
                if (
                    flags != (False, False)
                    or label != "normal"
                    or not (event := _event(item, scope, start, end))
                ):
                    continue
                if textless is None:
                    yield event
                else:
                    textless.append(event)
        if unclear and not proven:
            raise ValueError("outlook_calendar_visibility_invalid")
        if textless:
            raise ValueError("outlook_calendar_event_invalid")
