"""One event on a calendar shared with alice. Without the sharing rule alice gets 404.

https://developers.google.com/workspace/calendar/api/v3/reference/events/list
https://developers.google.com/workspace/calendar/api/v3/reference/events
https://developers.google.com/workspace/calendar/api/v3/reference/acl/delete
https://developers.google.com/workspace/calendar/api/guides/errors
"""

from contextlib import contextmanager
from urllib.parse import quote

from ._provider import ALICE, INDEXER, provider

CALENDAR = "c_4f1d2a9b7c3e@group.calendar.google.com"
PATH = f"/calendar/v3/calendars/{quote(CALENDAR, safe='')}/events"
QUERY = {"eventTypes": "default", "singleEvents": "false", "showDeleted": "false"}


def error(code, reason, message):
    detail = {"domain": "global", "reason": reason, "message": message}
    return code, {"error": {"errors": [detail], "code": code, "message": message}}


@contextmanager
def fixture(work, marker):
    event = {
        "kind": "calendar#event",
        "etag": '"3544718400000000"',
        "id": "6q9s2k8d1v4h7m3n5p0r2t4u6a",
        "status": "confirmed",
        "htmlLink": "https://www.google.com/calendar/event?eid=NnE5czJrOGQxdjRo",
        "created": "2026-03-01T09:00:00.000Z",
        "updated": "2026-03-01T10:00:00.000Z",
        "summary": "Planning",
        "description": f"<p>Notes {marker}</p>",
        "creator": {"email": "owner@example.com"},
        "organizer": {"email": CALENDAR, "displayName": "Team", "self": True},
        "start": {"dateTime": "2026-03-02T10:00:00+01:00", "timeZone": "Europe/Prague"},
        "end": {"dateTime": "2026-03-02T11:00:00+01:00", "timeZone": "Europe/Prague"},
        "iCalUID": "6q9s2k8d1v4h7m3n5p0r2t4u6a@google.com",
        "sequence": 0,
        "reminders": {"useDefault": True},
        "eventType": "default",
    }

    def answer(request):
        if (request.method, request.path) != ("GET", PATH) or not request.allowed:
            return error(404, "notFound", "Not Found")
        if request.query != QUERY:
            return error(400, "badRequest", "Bad Request")
        return 200, {
            "kind": "calendar#events",
            "etag": '"p33k9l2m4n6o8p"',
            "summary": "Team",
            "updated": event["updated"],
            "timeZone": "Europe/Prague",
            "accessRole": "owner" if request.user == INDEXER else "reader",
            "defaultReminders": [],
            "nextSyncToken": "CPDAlvWDx70CEPDAlvWDx70CGAU=",
            "items": [event],
        }

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        scope = {"calendar_id": CALENDAR}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore
