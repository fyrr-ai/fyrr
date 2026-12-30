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


def test_team_configuration():
    from file_scans import scan

    key = {"service_account": {"env": "FYRR_KEY"}}
    scope = {"group": "team@example.org", "admin": "admin@example.org"}
    with pytest.raises(ConfigError, match="requires sync"):
        scan("google-calendar", key, scope, {})
    token = {"access_token": {"env": "FYRR_TOKEN"}}
    for settings in (token, key | {"profiles": [{"user_id": "reader", **token}]}):
        with pytest.raises(ConfigError, match="service_account"):
            scan("google-calendar", settings, scope, {}, readers=())
    single = {"calendar_id": "team@example.org"}
    for invalid in (
        {},
        single | scope,
        single | {"since_days": 7},
        single | {"admin": scope["admin"]},
        {"group": scope["group"]},
        scope | {"admin": "bad"},
        scope | {"since_days": 0},
        scope | {"since_days": 366},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)


def test_team_calendars(monkeypatch):
    import json
    from datetime import UTC, datetime, timedelta

    from fake_http import WorldAdapter
    from file_scans import scan
    from google_drive.fake_drive import ADMIN, TOKEN_AUDIENCE, FakeDrive, FakeServer

    from fyrr_connectors import _http
    from fyrr_connectors.google_calendar import connector
    from fyrr_connectors.validate import MAX_ID_BYTES

    world = FakeDrive()
    members = []
    for uid in "abc":
        email = f"{uid}@example.org"
        world.user(email)
        members.append({"id": uid, "type": "USER", "status": "ACTIVE", "email": email})
    settings = {"service_account": {"env": "FYRR_KEY"}}
    scope = {"group": "team@example.org", "admin": ADMIN}
    known = {}
    calls = []
    directory = iter(())
    failure = None
    versions = iter(())
    monkeypatch.setattr("time.sleep", lambda _: None)
    late_refusal = False
    end = datetime.fromisoformat(EVENT["end"]["date"]).replace(tzinfo=UTC)
    now = end + timedelta(days=89)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(connector, "datetime", Clock)
    original = _http.session

    def answer(request):
        if request.method == "POST":
            assert request.url == TOKEN_AUDIENCE
            status, data = login.token(
                {k: v[0] for k, v in parse_qs(request.body.decode()).items()}
            )
            if (
                failure in ("token400", "token403")
                and login._tokens[data["access_token"]][0] == "a@example.org"
            ):
                return int(failure[-3:]), {}, {}
            return status, data, {}
        url = urlsplit(request.url)
        query = parse_qs(url.query)
        token = request.headers["Authorization"].removeprefix("Bearer ")
        calls.append(token)
        if token == "single":
            assert url.path == PATH and "timeMin" not in query
            return 200, PAGE | {"items": [EVENT], "nextSyncToken": "done"}, {}
        account, scopes = login._tokens[token]
        if account == ADMIN:
            assert scopes == {
                "https://www.googleapis.com/auth/admin.directory.group.member.readonly"
            }
            assert url.netloc == "admin.googleapis.com"
            assert url.path == "/admin/directory/v1/groups/team%40example.org/members"
            assert query["includeDerivedMembership"] == ["false"]
            return 200, {"members": next(directory, members)}, {}
        assert scopes == {"https://www.googleapis.com/auth/calendar.events.readonly"}
        assert url.netloc == "www.googleapis.com"
        assert url.path == "/calendar/v3/calendars/primary/events"
        assert "timeMax" not in query
        cutoff = datetime.fromisoformat(query["timeMin"][0])
        days = timedelta(days=scope.get("since_days", 90))
        assert cutoff == now - days
        event = EVENT
        if account == "a@example.org":
            if isinstance(failure, int):
                return failure, {}, {}
            if failure == "quota":
                return 403, {"error": {"errors": [{"reason": "rateLimitExceeded"}]}}, {}
            if failure == "nested":
                return 200, b"[" * 200_000 + b"]" * 200_000, {}
            if isinstance(failure, dict):
                if "pageToken" not in query:
                    first = [EVENT | {"location": "Changed"}, EVENT | {"id": "early"}]
                    return 200, PAGE | {"items": first, "nextPageToken": "more"}, {}
                event = EVENT | {"id": "later"} | failure
            else:
                event = next(versions, EVENT)
            if failure == "invalid":
                event = EVENT | {"visibility": "unknown"}
        items = [event] if end > cutoff else []
        items.extend(EVENT | {"id": v, "visibility": v} for v in ("private", "confidential"))
        if late_refusal and account == "a@example.org":
            if "pageToken" in query:
                return 403, {}, {}
            return 200, PAGE | {"items": items, "nextPageToken": "more"}, {}
        return 200, PAGE | {"accessRole": "owner", "items": items, "nextSyncToken": "done"}, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    def source():
        return scan("google-calendar", settings, scope, known, readers=())

    def changes():
        return [r for b in source().content(None) for r in b.changes.to_pylist()]

    def grants():
        return {
            g.root_id: g.readers for batch in source().permissions(None) for g in batch.documents
        }

    with FakeServer(world) as login:
        key = json.loads(login.service_account)
        monkeypatch.setenv("FYRR_KEY", json.dumps(key | {"token_uri": TOKEN_AUDIENCE}))
        monkeypatch.setattr(_http, "session", session)
        monkeypatch.setenv("FYRR_SINGLE", "single")
        single = scan(
            "google-calendar",
            {"access_token": {"env": "FYRR_SINGLE"}},
            {"calendar_id": scope["group"]},
            {},
        )
        [row] = next(single.content(None)).changes.to_pylist()
        assert calls == ["single"]
        assert row["root_id"] == "google-calendar:team@example.org:event123"
        assert row["source_revision"] == (
            "711bcba27aece804452f1b8de3d5c3fa0a08a3cd17d4261ce3e8261c0c1a615d:"
            "553fe61695b98b8dafce65d2587a8efd084cc49be9f1c8a8172b64ee5370074c"
        )
        calls.clear()
        for row in changes():
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            known[row["root_id"]] = row["source_revision"]
        assert len(calls) == 5 and len(login._tokens) == 4
        a, b, c = (f"google-calendar:{uid}:event123" for uid in "abc")
        alice, bob = ("usr:google-calendar:docs:a",), ("usr:google-calendar:docs:b",)
        assert known.keys() == {a, b, c}
        calls.clear()
        assert grants() == {a: alice, b: bob, c: ("usr:google-calendar:docs:c",)}
        assert len(calls) == 8 and len(login._tokens) == 8
        calls.clear()
        assert {u.id for batch in source().members(None) for u in batch.users} == {
            f"google-calendar:docs:{uid}" for uid in "abc"
        }
        assert len(calls) == 2 and len(login._tokens) == 9
        for kind in ("content", "reconcile", "permissions", "members"):
            directory = iter([members, members[1:]])
            with pytest.raises(ValueError, match="google_calendar_group_changed"):
                next(source().run(kind, None))
        directory = iter([[members[0], members[0]]])
        with pytest.raises(ValueError, match="google_calendar_group_invalid"):
            grants()
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 7)
            with pytest.raises(ValueError, match="request_limit"):
                grants()
        with monkeypatch.context() as patch:
            patch.setattr(connector, "MAX_ENTRIES", 8)
            with pytest.raises(ValueError, match="document_limit"):
                changes()

        prefix = "google-calendar:a:"
        longest = "a" * (MAX_ID_BYTES - len(prefix.encode()))
        versions = iter([EVENT | {"id": longest}])
        assert prefix + longest in {row["root_id"] for row in changes() if row["op"] == "upsert"}

        members.pop()
        for failure, reason in (
            ({"id": "a" * 600}, "unreadable"),
            ({"id": longest + "a"}, "unreadable"),
            ({"updated": "0001-01-01T00:00:00+14:00"}, "unreadable"),
            ("nested", "unreadable"),
            ("token400", "unreadable"),
            ("token403", "forbidden"),
            (500, "unreadable"),
            (401, "unreadable"),
            ("invalid", "unreadable"),
            ("quota", "unreadable"),
            (404, "not_found"),
            (403, "forbidden"),
        ):
            calls.clear()
            assert grants() == {a: (), b: bob, c: ()}, failure
            if failure == 500:
                assert len(calls) == 10  # Two Directory reads, six attempts for A, two reads of B.
            [gone] = changes()
            assert gone["op"] == "delete" and gone["root_id"] == c
            listing = source()
            assert set(next(listing.listing(None)).root_ids) == {a, b}
            assert listing._unread_counts() == {reason: 1}
            failure = None
            assert grants() == {a: alice, b: bob, c: ()}
        del known[c]
        edited = EVENT | {"location": "Praha"}
        for pair in ((edited, EVENT), (EVENT, edited)):
            versions = iter(pair)
            assert grants() == {a: (), b: bob}
        with monkeypatch.context() as patch:
            patch.setitem(known, a, "previous")
            assert grants() == {a: (), b: bob}
        late_refusal = True
        assert grants() == {a: (), b: bob}
        late_refusal = False
        failure = 403
        now += timedelta(days=1)
        assert grants() == {a: (), b: ()}
        [gone] = changes()
        assert gone["op"] == "delete" and gone["root_id"] == b
        assert next(source().listing(None)).root_ids == [a]
        scope["since_days"] = 91
        failure = None
        members.pop(0)
        assert grants() == {a: (), b: bob}
        members[0]["status"] = "SUSPENDED"
        assert grants() == {a: (), b: ()}
        assert {row["root_id"] for row in changes() if row["op"] == "delete"} == {a, b}
