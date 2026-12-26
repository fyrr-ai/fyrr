"""One Outlook calendar through the installed provider, loopback Graph and Arrow."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.outlook_calendar.config import Scope

OWNER = "33333333-3333-4333-8333-333333333333"
USERS = {
    "alice": "44444444-4444-4444-8444-444444444444",
    "bob": "55555555-5555-4555-8555-555555555555",
}
SCOPE = {
    "owner_id": OWNER,
    "calendar_id": "AAMk+/A=",
    "start_date": "2026-03-01",
    "end_date": "2026-04-01",
}
PATH = f"/v1.0/users/{OWNER}/calendars/AAMk%2B%2FA%3D/calendarView"
EVENT = {
    "id": "E1",
    "changeKey": "v1",
    "type": "occurrence",
    "isCancelled": False,
    "isDraft": False,
    "isAllDay": False,
    "sensitivity": "normal",
    "subject": "Přehled",
    "body": {"contentType": "text", "content": "a < b & 東京"},
    "start": {"dateTime": "2026-02-28T23:45:00.0000000", "timeZone": "UTC"},
    "end": {"dateTime": "2026-03-01T00:15:00.0000000", "timeZone": "UTC"},
    "webLink": "https://outlook.live.com/calendar/item/E1",
}


@pytest.fixture
def graph(monkeypatch):
    for who in ("primary", *USERS):
        monkeypatch.setenv("FYRR_TEST_" + who.upper(), who)
    views = {}
    items = [EVENT]
    last: list[dict] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            token = self.headers.get("Authorization", "")
            who = token.removeprefix("Bearer ")
            if token != f"Bearer {who}" or who not in ("primary", *USERS):
                return self.send_json(401, {})
            if url.path == "/v1.0/me" and who in USERS:
                return self.send_json(200, {"id": USERS[who], "accountEnabled": True})
            if (
                url.path != PATH
                or self.headers.get("Prefer")
                != 'IdType="ImmutableId", outlook.timezone="UTC", outlook.body-content-type="text"'
            ):
                return self.send_json(400, {})
            if url.query == "$skiptoken=x%2By":
                if views.get(who) == "partial":
                    return self.send_json(403, {})
                return self.send_json(200, {"value": last})
            if parse_qs(url.query) != {
                "startDateTime": ["2026-03-01T00:00:00Z"],
                "endDateTime": ["2026-04-01T00:00:00Z"],
                "$select": [
                    "id,changeKey,type,isCancelled,isDraft,sensitivity,"
                    "subject,start,end,body,webLink,location,isAllDay"
                ],
                "$top": ["25"],
            }:
                return self.send_json(400, {})
            link = server.endpoint + PATH + "?$skiptoken=x%2By"
            view = views.get(who)
            page = items
            if view == "limited":
                page = [EVENT | {"body": {"contentType": "text", "content": ""}}]
            elif view == "private":
                page = [EVENT | {"sensitivity": "private"}]
            elif view in ("v1", "v2"):
                page = [EVENT | {"changeKey": view}]
            self.send_json(200, {"value": page, "@odata.nextLink": link})

    with Serving(Handler) as server:
        settings = {"access_token": {"env": "FYRR_TEST_PRIMARY"}, "api_endpoint": server.endpoint}

        def run(kind):
            return testkit.run_sync(
                "outlook-calendar",
                kind,
                settings=settings,
                scope=SCOPE,
                readers=["grp:ops"],
            ).documents[-1]["body"]

        yield run, items, last, settings, views


def _midnight(day):
    return {"dateTime": f"{day}T00:00:00.0000000", "timeZone": "UTC"}


def test_calendar_view(graph):
    run, items, last, *_ = graph
    for change in (
        {"sensitivity": "private"},
        {"sensitivity": "personal"},
        {"sensitivity": "confidential"},
        {"isCancelled": True},
        {"isDraft": True},
        # All-day events next to the window, as a calendar west or east of UTC lists them.
        {"start": _midnight("2026-02-28"), "end": _midnight("2026-03-01")},
        {"start": _midnight("2026-04-01"), "end": _midnight("2026-04-02")},
    ):
        items.append(EVENT | change | {"id": str(len(items))})
    last.append(
        EVENT
        | {
            "id": "e1",
            "type": "exception",
            "subject": None,
            "location": {"displayName": " Zlín 東京 "},
            "isAllDay": True,
            "start": _midnight("2026-03-02"),
            "end": _midnight("2026-03-03"),
            "body": {"contentType": "html", "content": "<p>Ré<b>sumé</b> 🦊 &amp; 東京</p>"},
        }
    )
    first, second = run("content")["changes"]
    roots = [f"outlook-calendar:{OWNER}:AAMk+/A=:{event}" for event in ("E1", "e1")]
    assert [first["root_id"], second["root_id"]] == roots
    assert first["readers"] == ["grp:ops"]
    assert first["metadata"] == {
        "source_type": "outlook-calendar-event",
        "source_uri": EVENT["webLink"],
        "title": "Přehled",
        "project": "AAMk+/A=",
        "labels": [],
    }
    span = "2026-02-28T23:45:00Z to 2026-03-01T00:15:00Z"
    assert first["sections"][0]["text"] == f"Přehled\n\n{span}\n\na < b & 東京"
    assert second["sections"][0]["text"] == (
        "(No subject)\n\n2026-03-02T00:00:00Z to 2026-03-03T00:00:00Z\n"
        "All day\nZlín 東京\n\nRésumé 🦊 & 東京"
    )
    listing = run("reconcile")
    assert listing["complete"] and listing["root_ids"] == roots
    items[0] = EVENT | {"end": {"dateTime": "2026-03-01T00:00:00.0000001", "timeZone": "UTC"}}
    updated = run("content")["changes"][0]
    assert "00:00:00.0000001Z" in updated["sections"][0]["text"]
    assert updated["source_revision"] != first["source_revision"]
    last.clear()
    items[0] = EVENT | {"sensitivity": "private"}
    assert run("reconcile")["root_ids"] == []


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"id": "E1", "sensitivity": "private"}, "listing"),
        ({"error": {}}, "visibility"),
        ({"changeKey": None}, "event"),
        ({"isDraft": 0}, "visibility"),
        ({"sensitivity": None}, "visibility"),
        ({"type": "seriesMaster"}, "visibility"),
        ({"end": {"dateTime": "2026-03-01T00:15:00", "timeZone": "PST"}}, "time"),
        ({"start": EVENT["end"], "end": EVENT["start"]}, "range"),
        ({"start": {"dateTime": "2026-03-01T00:00:00Z", "timeZone": "UTC"}}, "time"),
        ({"body": None}, "event"),
        ({"isAllDay": "false"}, "event"),
        ({"location": {"displayName": 42}}, "event"),
        ({"webLink": "http://example.org"}, "link"),
    ],
)
def test_invalid_last_page(graph, change, error):
    run, _, last, *_ = graph
    last.append(EVENT | {"id": "E2"} | change)
    with pytest.raises(ValueError, match=f"^outlook_calendar_{error}_invalid$"):
        run("reconcile")


def test_explicit_scope():
    for invalid in (
        {"owner_id": "me"},
        {"calendar_id": ".."},
        {"calendar_id": "AAMk\n"},
        {"start_date": "2026-02-29"},
        {"end_date": "2026-03-01"},
        {"end_date": "2027-03-03"},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(SCOPE | invalid)


def test_calendar_access(graph):
    _, _, _, settings, views = graph
    settings["profiles"] = [
        {"user_id": uid, "access_token": {"env": "FYRR_TEST_" + who.upper()}}
        for who, uid in USERS.items()
    ]
    source = dict(
        provider="outlook-calendar",
        source_id="calendar",
        permissions="sync",
        settings=settings,
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    prefix = "usr:graph:" + urlsplit(settings["api_endpoint"]).netloc + ":"
    revisions = {}
    for version in ("v1", "v2"):
        views["primary"] = version
        [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[version] = row["source_revision"]
    assert revisions["v1"] != revisions["v2"]
    # The old revision of this timed event had no place or all-day marker either.
    previous = "c15e1866be297f6ad2316c2f5b2dfbb0eb673fce3c1f42db73d17116a0dc7df3"
    views["primary"] = "v1"
    for known in (previous, revisions["v1"]):
        pages = iter([[(row["root_id"], known)]])
        api = runtime.open_connector(
            source, revision_view=(None, lambda pages=pages: next(pages, []))
        )
        assert bool(list(api.content(None))) == (known == previous)

    # A complete read must match both the primary and the indexed event version.
    states = ("v1", "v2", "private", "limited", "partial")
    for indexed, primary, alice, bob in product(revisions, revisions, states, states):
        views.update(primary=primary, alice=alice, bob=bob)
        revision = revisions[indexed]
        pages = iter([[(row["root_id"], revision)]])
        api = runtime.open_connector(
            source, revision_view=(None, lambda pages=pages: next(pages, []))
        )
        [grant] = next(api.permissions(None)).documents
        expected = tuple(
            prefix + uid for who, uid in USERS.items() if views[who] == primary == indexed
        )
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)
