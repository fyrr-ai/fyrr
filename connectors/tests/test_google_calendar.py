"""Calendar event visibility and completeness through the installed provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.google_calendar.config import Scope, Settings

PATH = "/calendar/v3/calendars/team%40example.org/events"
EVENT = {
    "id": "event123",
    "status": "confirmed",
    "summary": "Plán",
    "htmlLink": "https://calendar.google.com/calendar/event?eid=shared",
    "description": "<p>Tým &amp; 東京</p><script>hidden</script>",
    "location": "Zlín",
    "updated": "2026-03-01T10:00:00Z",
    "start": {"date": "2026-03-02"},
    "end": {"date": "2026-03-03"},
    "attendees": [{"email": "hidden@example.org"}],
}
PAGE = {"kind": "calendar#events", "accessRole": "reader"}


@pytest.fixture
def calendar(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CALENDAR", "synthetic")
    first = {**PAGE, "nextPageToken": "a+b", "items": []}
    last = {**PAGE, "nextSyncToken": "done", "items": [EVENT]}

    views = {"Bearer synthetic": (first, last)}

    class Handler(JsonHandler):
        def do_GET(self):
            path = urlsplit(self.path)
            params = parse_qs(path.query)
            auth = self.headers.get("Authorization")
            if path.path != PATH or auth not in views:
                return self.send_json(400, {})
            token = params.pop("pageToken", [])
            if token not in ([], ["a+b"]) or params != {
                "eventTypes": ["default"],
                "singleEvents": ["false"],
                "showDeleted": ["false"],
            }:
                return self.send_json(400, {})
            answer = views[auth][int(bool(token))]
            if reason := answer.pop("refused", None):
                return self.send_json(403, {"error": {"errors": [{"reason": reason}]}})
            self.send_json(200, answer)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_CALENDAR"},
        }

        def run(kind="reconcile"):
            return testkit.run_sync(
                "google-calendar",
                kind,
                settings=settings,
                scope={"calendar_id": "team@example.org"},
            ).documents[-1]["body"]

        yield run, settings, views


def test_calendar(calendar, monkeypatch):
    run, settings, views = calendar
    first, last = views["Bearer synthetic"]
    first["items"] = [
        {"id": "cancelled", "status": "cancelled"},
        {**EVENT, "id": "private", "visibility": "private"},
        {**EVENT, "id": "secret", "visibility": "confidential"},
        {**EVENT, "id": "copy1", "privateCopy": True},
    ]
    last["items"] = [
        EVENT | {"recurrence": ["EXDATE;VALUE=DATE:20260309", "RRULE:FREQ=WEEKLY;BYDAY=MO"]},
        EVENT
        | {
            "id": "event123_20260316",
            "recurringEventId": EVENT["id"],
            "start": {"date": "2026-03-17"},
            "end": {"date": "2026-03-18"},
            "htmlLink": "https://calendar.google.com/calendar/event?eid=moved",
        },
    ]
    [event, moved] = run("content")["changes"]
    assert moved["root_id"] == "google-calendar:team@example.org:event123_20260316"
    assert moved["sections"] == [{"text": "Plán\n\n2026-03-17 - 2026-03-18\nZlín\nTým & 東京"}]
    assert event["root_id"] == "google-calendar:team@example.org:event123"
    assert event["readers"] == ["grp:testkit"]
    assert event["sections"] == [
        {
            "text": "Plán\n\n2026-03-02 - 2026-03-03\nRepeats: FREQ=WEEKLY;BYDAY=MO\n"
            "EXDATE;VALUE=DATE:20260309\nZlín\nTým & 東京"
        }
    ]
    assert event["metadata"] == {
        "source_type": "google-calendar-event",
        "source_uri": EVENT["htmlLink"],
        "project": "team@example.org",
        "status": "confirmed",
        "title": "Plán",
        "updated_at": EVENT["updated"],
        "labels": [],
    }
    for link in (
        None,
        "javascript:alert(1)",
        "https:///empty",
        "https://user@host/",
        "https://[",
        "https://bad|host/event",
        "https://bad%7Chost/event",
        "https://host/event%2",
        "https://999.1.1.1/event",
        "https://host/event name",
        "https://host/\\event",
        "https://host:0/event",
        "https://host/" + "a" * 4096,
    ):
        last["items"] = [EVENT | {"htmlLink": link}]
        [fallback] = run("content")["changes"]
        assert fallback["metadata"]["source_uri"] == settings["api_endpoint"] + PATH + "/event123"
    last["items"] = [
        {
            **EVENT,
            "start": {"dateTime": "2026-03-01T10:00:00+02:00"},
            "end": {"dateTime": "2026-03-01T11:00:00+02:00"},
        }
    ]
    result = run()
    assert result["complete"] and result["root_ids"] == [event["root_id"]]
    last["items"] = []
    assert run()["root_ids"] == []
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    last["refused"] = "rateLimitExceeded"
    assert run()["complete"] and waits == [4]
    last["refused"] = "quotaExceeded"
    with pytest.raises(ValueError, match="http_failure"):
        run()
    assert waits == [4]


def test_calendar_rejects_incomplete_listing(calendar):
    run, _, views = calendar
    first, last = views["Bearer synthetic"]
    changes: dict
    for changes in (
        {"accessRole": "freeBusyReader"},
        {"nextSyncToken": "extra"},
        {"error": {}},
        {"partial": True},
        {"kind": "calendar#calendarList"},
        {"nextPageToken": "a+b "},
        {"nextPageToken": ""},
        {"items": None},
    ):
        with pytest.raises(ValueError, match="google_calendar_page_invalid"):
            first.update(changes)
            run()
        first.clear()
        first.update(PAGE, nextPageToken="a+b", items=[])
    del last["nextSyncToken"]
    for token in ({}, {"nextPageToken": "a+b"}):
        last.update(token, items=[])
        with pytest.raises(ValueError, match="google_calendar_page_invalid"):
            run()


def test_calendar_refuses_unknown_visibility_and_invalid_events(calendar):
    run, _, views = calendar
    first, last = views["Bearer synthetic"]
    for change in (
        {"visibility": "unknown"},
        {"privateCopy": 0},
        {"eventType": "birthday"},
        {"status": "unknown"},
        {"id": "../other"},
        {"start": {"dateTime": "2026-01-02T03:04:05"}},
        {"updated": "2026-01-01"},
        {"recurrence": "RRULE:FREQ=WEEKLY"},
        {"recurrence": [None]},
    ):
        last["items"] = [EVENT | change]
        with pytest.raises(ValueError, match="google_calendar_event_invalid"):
            run()
    first["items"] = [{**EVENT, "visibility": "private"}]
    last["items"] = [EVENT]
    with pytest.raises(ValueError, match="google_calendar_event_invalid"):
        run()
    for alias in ("primary", "team@example.org\n", "a/b@example.org"):
        with pytest.raises(ConfigError):
            Scope.parse({"calendar_id": alias})


def test_delegated_calendar(calendar, monkeypatch):
    _, settings, views = calendar
    settings["profiles"] = []
    for user in ("alice", "bob"):
        env = f"FYRR_TEST_{user.upper()}"
        monkeypatch.setenv(env, user)
        settings["profiles"].append({"user_id": user, "access_token": {"env": env}})
    source = {
        "provider": "google-calendar",
        "permissions": "sync",
        "source_id": "team",
        "scope": {"calendar_id": "team@example.org"},
        "settings": settings,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    first, last = views["Bearer synthetic"]
    last["items"] = []
    full = {**first, "items": [EVENT]}
    states = {
        "original": (full, last),
        "edited": ({**first, "items": [{**EVENT, "location": "Praha"}]}, last),
        "redacted": ({**first, "items": [{**EVENT, "description": ""}]}, last),
        "repeating": ({**first, "items": [EVENT | {"recurrence": ["RRULE:FREQ=DAILY"]}]}, last),
        "private": ({**first, "items": [{**EVENT, "visibility": "private"}]}, last),
        "partial": (full, {**PAGE, "items": []}),
        "missing": (first, last),
    }
    revisions = {}
    root = "google-calendar:team@example.org:event123"
    for version in ("original", "edited"):
        views["Bearer synthetic"] = states[version]
        [row] = next(scan({}).content(None)).changes.to_pylist()
        assert row["root_id"] == root and not row["readers"]
        assert row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[version] = row["source_revision"]
    assert revisions["original"] != revisions["edited"]

    other = EVENT | {"htmlLink": "https://calendar.google.com/calendar/event?eid=other"}
    alternate = (first | {"items": [other]}, last)
    views["Bearer synthetic"] = alternate
    [relinked] = next(scan({root: revisions["original"]}).content(None)).changes.to_pylist()
    assert relinked["source_revision"] != revisions["original"]
    assert not list(scan({root: relinked["source_revision"]}).content(None))
    # Both profiles see the original event through distinct personal links.
    bob_event = EVENT | {"htmlLink": EVENT["htmlLink"] + "&authuser=1"}
    views["Bearer bob"] = (first | {"items": [bob_event]}, last)
    for primary, alice, indexed in product(("original", "edited", "private"), states, revisions):
        views["Bearer synthetic"] = states[primary]
        views["Bearer alice"] = alternate if alice == "original" else states[alice]
        revision = revisions[indexed]
        [grant] = next(scan({root: revision}).permissions(None)).documents
        expected = tuple(
            f"usr:profile:team:{user}"
            for user, view in (("alice", alice), ("bob", "original"))
            if view == primary == indexed
        )
        assert grant.root_id == root and grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)

    known = {root: revisions["original"]}
    views["Bearer synthetic"] = states["partial"]
    with pytest.raises(ValueError, match="google_calendar_page_invalid"):
        next(scan(known).permissions(None))
    views["Bearer synthetic"], views["Bearer alice"] = states["original"], states["partial"]
    assert [user.id for user in next(scan(known).members(None)).users] == ["profile:team:bob"]
    views["Bearer synthetic"] = states["private"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == root

    alice, bob = settings["profiles"]
    for field in ("user_id", "access_token"):
        with monkeypatch.context() as patch:
            patch.setitem(alice, field, bob[field])
            with pytest.raises(ConfigError):
                Settings.parse(settings)
