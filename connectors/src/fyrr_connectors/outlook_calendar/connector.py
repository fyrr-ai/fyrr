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
from .._snapshot_http import client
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
        revision = hashlib.sha256((row.source_revision + self.change_key).encode()).hexdigest()
        return replace(row, source_revision=revision)


def _utc(value) -> str:
    match value:
        case {"timeZone": "UTC", "dateTime": str(timestamp)} if _TIME.fullmatch(timestamp):
            try:
                datetime.fromisoformat(timestamp)
            except ValueError:
                pass
            else:
                # Compare normalized UTC strings to retain Graph's seventh fractional digit.
                return timestamp.rstrip("0").rstrip(".") if "." in timestamp else timestamp
    raise ValueError("outlook_calendar_time_invalid")


def _event(item: dict, scope: Scope, start: str, end: str) -> Document | None:
    match item:
        case {
            "changeKey": str(key),
            "subject": (str() | None) as subject,
            "body": {"contentType": "text" | "html" as kind, "content": str(content)},
            "webLink": str(link),
        }:
            check_text("changeKey", key, MAX_ID_BYTES)
            url = urlsplit(link)
            if url.scheme != "https" or not url.hostname or url.username is not None:
                raise ValueError("outlook_calendar_link_invalid")
        case _:
            raise ValueError("outlook_calendar_event_invalid")
    first = _utc(item.get("start"))
    last = _utc(item.get("end"))
    if last < first:
        raise ValueError("outlook_calendar_range_invalid")
    # Graph selects an all-day event by the calendar's time zone but shows it at midnight UTC,
    # so one on the day before or after the window can be listed.
    if first >= end or (last <= start and first < start):
        return None
    body = text(content) if kind == "html" else content
    span = f"{first}Z to {last}Z"
    return _Event(
        change_key=key,
        root_id=f"outlook-calendar:{scope.owner_id}:{scope.calendar_id}:{item['id']}",
        source_type="outlook-calendar-event",
        source_uri=link,
        title=subject if subject and subject.strip() else "(No subject)",
        text=f"{span}\n\n{body}" if body else span,
        project=scope.calendar_id,
    )


class OutlookCalendar(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        # /me would switch mailboxes with each delegated token.
        calendar = quote(scope.calendar_id, safe="")
        path = f"/v1.0/users/{scope.owner_id}/calendars/{calendar}/calendarView"
        start = scope.start_date + "T00:00:00"
        end = scope.end_date + "T00:00:00"
        params = {
            "startDateTime": start + "Z",
            "endDateTime": end + "Z",
            "$select": "id,changeKey,type,isCancelled,isDraft,sensitivity,"
            "subject,start,end,body,webLink",
            "$top": "25",
        }
        seen: set[str] = set()
        with client(settings.api_endpoint, {**settings.headers(), "Prefer": _PREFER}) as api:
            for item in pages(api, path, params=params):
                match item:
                    case {
                        "id": str(identity),
                        "type": "singleInstance" | "occurrence" | "exception",
                        "isCancelled": bool(cancelled),
                        "isDraft": bool(draft),
                        "sensitivity": "normal" | "personal" | "private" | "confidential" as label,
                    } if not item.keys() & {"error", "@removed"}:
                        check_text("id", identity, MAX_ID_BYTES)
                        # Even a hidden duplicate can contradict a previous page.
                        if identity in seen:
                            raise ValueError("outlook_calendar_listing_invalid")
                        seen.add(identity)
                        if (
                            not cancelled
                            and not draft
                            and label == "normal"
                            and (event := _event(item, scope, start, end))
                        ):
                            yield event
                    case _:
                        raise ValueError("outlook_calendar_visibility_invalid")
