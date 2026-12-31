"""Normal, published occurrences in Microsoft Graph calendar views."""

import hashlib
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from urllib.parse import quote, urlsplit

from .. import _http
from .._graph import pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._snapshot import MAX_KNOWN, Document, Grant
from ..arrow import Upsert
from ..config import ConfigError
from ..consistency import consistent_read
from ..outlook.team import _counted_pages, _members
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, check_text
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
            ("v2:" + row.source_revision + self.change_key).encode("utf-8", "replace")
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


def _event(item: dict, owner: str, calendar: str, start: str, end: str) -> Document | None:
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
    root = f"outlook-calendar:{owner}:{calendar}:{item['id']}"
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
        project=calendar,
    )


class OutlookCalendar(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        team = bool(context.scope.group_id)
        if team and (not context.settings.app or context.permissions != "sync"):
            raise ConfigError("scope.group_id", "team calendars require app and sync")
        super().__init__(context, team=team)

    @contextmanager
    def _run(self):
        scope = self.context.scope
        if not scope.group_id:
            yield
            return
        with self._client(Prefer=_PREFER) as api:
            # Both calendar walks share the group, window and request budget.
            members = consistent_read(
                partial(_members, api, scope.group_id), attempts=2, error="outlook_group_changed"
            )
            self._owners = {uid: self._graph_reader(uid) for uid, email in members.items() if email}
            self._unread_parts = dict.fromkeys(members.keys() - self._owners.keys(), "unreadable")
            now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
            self._start = (now - timedelta(days=scope.since_days or 90)).isoformat()
            self._end = (now + timedelta(days=365)).isoformat()
            self._api = api
            yield

    def content(self, cursor):
        with self._run():
            yield from super().content(cursor)

    def listing(self, cursor):
        with self._run():
            yield from super().listing(cursor)

    def _confirmed_access(self):
        if not self.context.scope.group_id:
            return super()._confirmed_access()
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        with self._run():
            first, second = self._access_revisions(), self._access_revisions()
            return set(self._owners.values()), {
                root: Grant(revision, (self._owners[root.split(":")[1]],))
                for root, revision in first.items()
                if second.get(root) == revision == self._known.get(root)
            }

    def _unread_reason(self, root: str) -> str | None:
        return self._unread_parts.get(root.partition(":")[2].partition(":")[0])

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        if scope.group_id:
            self._total = 0
            for uid in self._owners:
                path = f"/v1.0/users/{uid}/calendar/calendarView"
                try:
                    # An invalid last page invalidates the entire owner's view.
                    events = list(
                        self._events(self._api, path, uid, "primary", self._start, self._end)
                    )
                except (ValueError, _http.ApiError) as error:
                    if str(error) in ("request_limit", "document_limit"):
                        raise
                    self._unread_parts[uid] = "unreadable"
                    continue
                yield from events
            return
        assert scope.owner_id and scope.calendar_id and scope.start_date and scope.end_date
        calendar = quote(scope.calendar_id, safe="")
        path = f"/v1.0/users/{scope.owner_id}/calendars/{calendar}/calendarView"
        with self._client(Prefer=_PREFER) as api:
            yield from self._events(
                api,
                path,
                scope.owner_id,
                scope.calendar_id,
                scope.start_date + "T00:00:00",
                scope.end_date + "T00:00:00",
            )

    def _events(self, api, path, owner, calendar, start, end) -> Iterator[Document]:
        params = {
            "startDateTime": start + "Z",
            "endDateTime": end + "Z",
            "$select": "id,changeKey,type,isCancelled,isDraft,sensitivity,"
            "subject,start,end,body,webLink,location,isAllDay",
            "$top": "25",
        }
        team = self.context.scope.group_id is not None
        items = (
            _counted_pages(api, path, params, ValueError("outlook_calendar_listing_invalid"))
            if team
            else pages(api, path, params=params, entry_limit_error=ValueError("document_limit"))
        )
        seen: set[str] = set()
        proven = unclear = False
        textless: list[Document] | None = []
        for item in items:
            if team:
                # Hidden events consume the same listing budget.
                self._total += 1
                if self._total > _http.MAX_ENTRIES:
                    raise ValueError("document_limit")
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
            if textless is not None and isinstance(body, dict) and body.get("content") is not None:
                yield from textless
                textless = None
            if (
                flags != (False, False)
                or label != "normal"
                or not (event := _event(item, owner, calendar, start, end))
            ):
                continue
            if team:
                check_text("root_id", event.root_id, MAX_ID_BYTES)
                check_text("webLink", event.source_uri, MAX_URI_BYTES)
                if "\0" in event.text or "\0" in event.title:
                    raise ValueError("outlook_calendar_event_invalid")
            if textless is None:
                yield event
            else:
                textless.append(event)
        if unclear and (team or not proven):
            raise ValueError("outlook_calendar_visibility_invalid")
        if textless:
            raise ValueError("outlook_calendar_event_invalid")
