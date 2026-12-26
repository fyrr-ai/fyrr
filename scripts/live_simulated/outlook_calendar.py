"""One meeting in a calendar that its owner, the indexer, shares with alice.

https://learn.microsoft.com/en-us/graph/api/calendar-list-calendarview
https://learn.microsoft.com/en-us/graph/api/user-list-calendarview (body-content-type)
https://learn.microsoft.com/en-us/graph/api/resources/event
https://learn.microsoft.com/en-us/graph/api/user-get
https://learn.microsoft.com/en-us/graph/outlook-get-shared-events-calendars

Without a share the last page promises only "an error". This one is a 403.
"""

from contextlib import contextmanager
from urllib.parse import quote, unquote, urlsplit

from ._graph import IDS
from ._provider import ALICE, INDEXER, provider

CALENDAR = "AAMkAGVmMDEzMTM4LTZmYWUtNDdkNC1hMDZiLTU1OGY5OTZhYmY4OABGAAAAAAAiQ8W967B7TKBjgx9rVEUR="
EVENT = "AAkALgAAAAAAHYQDEapmEc2byACqAC-EWg0AIiLKjG2I7E_Xv0_ys6MD0wAAGvliqQAAEA=="
PREFER = {'IdType="ImmutableId"', 'outlook.timezone="UTC"', 'outlook.body-content-type="text"'}


@contextmanager
def fixture(work, marker):
    view = f"/v1.0/users/{IDS[INDEXER]}/calendars/{CALENDAR}/calendarView"
    # The answer has only the selected properties, so the event needs no others.
    event = {
        "id": EVENT,
        "changeKey": "IiLKjG2I7E+Xv0+ys6MD0wAGQWZyDw==",
        "type": "singleInstance",
        "isCancelled": False,
        "isDraft": False,
        "isAllDay": False,
        "location": {"displayName": "Conference room"},
        "sensitivity": "normal",
        "subject": "Quarterly planning",
        "start": {"dateTime": "2026-03-10T09:00:00.0000000", "timeZone": "UTC"},
        "end": {"dateTime": "2026-03-10T10:00:00.0000000", "timeZone": "UTC"},
        "body": {"contentType": "text", "content": f"Agenda {marker}\r\n"},
        "webLink": "https://outlook.office365.com/owa/?itemid="
        + quote(EVENT, safe="")
        + "&exvsurl=1&path=/calendar/item",
    }

    def answer(request):
        path, query = unquote(request.path), request.query
        if request.method != "GET":
            return error(405, "Request_BadRequest")
        if path == "/v1.0/me":
            # accountEnabled is returned only on $select.
            if query != {"$select": "id,accountEnabled"}:
                return error(400, "Request_BadRequest")
            return 200, {"id": IDS[request.user], "accountEnabled": True}
        if not request.allowed:
            return error(403, "ErrorAccessDenied")
        if path != view:
            return error(404, "ErrorItemNotFound")
        fields = query.get("$select", "").split(",")
        if (
            query.keys() != {"startDateTime", "endDateTime", "$select", "$top"}
            or not 1 <= int(query["$top"]) <= 1000
            or not event.keys() >= set(fields)
            or set(request.headers.get("Prefer", "").split(", ")) != PREFER
        ):
            return error(400, "ErrorInvalidParameter")
        found = (
            event["start"]["dateTime"] < query["endDateTime"]
            and event["end"]["dateTime"] > query["startDateTime"]
        )
        item = {"@odata.etag": f'W/"{event["changeKey"]}"'} | {key: event[key] for key in fields}
        return 200, {"value": [item] if found else []}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": IDS[ALICE], "access_token": {"env": ALICE}}],
        }
        scope = {
            "owner_id": IDS[INDEXER],
            "calendar_id": CALENDAR,
            "start_date": "2026-03-01",
            "end_date": "2026-04-01",
        }
        reader = f"usr:graph:{urlsplit(service.endpoint).netloc}:{IDS[ALICE]}"
        yield settings, scope, service.env, reader, service.revoke, service.restore


def error(status, code):
    return status, {"error": {"code": code, "message": ""}}
