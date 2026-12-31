"""Outlook calendars through the installed provider, loopback Graph and Arrow."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from fake_http import JsonHandler, Serving
from file_scans import scan
from test_onedrive import graph_object

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.outlook_calendar.config import Scope
from fyrr_connectors.validate import MAX_ID_BYTES, MAX_URI_BYTES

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
    "@odata.type": "#microsoft.graph.event",
    "id": "E1",
    "changeKey": "v1",
    "type": "occurrence",
    "isCancelled": False,
    "isDraft": False,
    "isAllDay": False,
    "sensitivity": "normal",
    "subject": "Přehled",
    "body": graph_object("itemBody", contentType="text", content="a < b & 東京"),
    "start": graph_object(
        "dateTimeTimeZone", dateTime="2026-02-28T23:45:00.0000000", timeZone="UTC"
    ),
    "end": graph_object("dateTimeTimeZone", dateTime="2026-03-01T00:15:00.0000000", timeZone="UTC"),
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
            views.setdefault("calls", []).append(self.path)
            url = urlsplit(self.path)
            token = self.headers.get("Authorization", "")
            who = token.removeprefix("Bearer ")
            if token != f"Bearer {who}" or who not in ("primary", *USERS):
                return self.send_json(401, {})
            if url.path == "/v1.0/me" and who in USERS:
                me = views.get("me", graph_object("user", id=USERS[who], accountEnabled=True))
                return self.send_json(200, me)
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
            if isinstance(view, dict):
                return self.send_json(200, view)
            if view == "limited":
                page = [EVENT | {"body": graph_object("itemBody", contentType="text", content="")}]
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


def midnight(day):
    return graph_object("dateTimeTimeZone", dateTime=f"{day}T00:00:00.0000000", timeZone="UTC")


def test_calendar_view(graph):
    run, items, last, _, views = graph
    for change in (
        {"sensitivity": "private"},
        {"sensitivity": "personal"},
        {"sensitivity": "confidential"},
        {"isCancelled": True},
        {"isDraft": True},
        # All-day events next to the window, as a calendar west or east of UTC lists them.
        {"start": midnight("2026-02-28"), "end": midnight("2026-03-01")},
        {"start": midnight("2026-04-01"), "end": midnight("2026-04-02")},
    ):
        items.append(EVENT | change | {"id": str(len(items))})
    last.append(
        EVENT
        | {
            "id": "e1",
            "type": "exception",
            "subject": None,
            "location": graph_object("location", displayName=" Zlín 東京 "),
            "isAllDay": True,
            "start": midnight("2026-03-02"),
            "end": midnight("2026-03-03"),
            "body": graph_object(
                "itemBody", contentType="html", content="<p>Ré<b>sumé</b> 🦊 &amp; 東京</p>"
            ),
        }
    )
    first, second = run("content")["changes"]
    roots = [f"outlook-calendar:{OWNER}:AAMk+/A=:{event}" for event in ("E1", "e1")]
    assert [first["root_id"], second["root_id"]] == roots
    assert len(views["calls"]) == 2
    assert (
        first["source_revision"]
        == "5aa36e6766a3d76e36b6e1fa0c8baae12aee33ddc2ac04d6d8350fd64619979b"
    )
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
    items[0] = EVENT | {"end": {**EVENT["end"], "dateTime": "2026-03-01T00:00:00.0000001"}}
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
        ({"changeKey": 1}, "event"),
        ({"isDraft": 0}, "visibility"),
        ({"sensitivity": "secret"}, "visibility"),
        ({"type": "seriesMaster"}, "visibility"),
        ({"end": {"dateTime": "2026-03-01T00:15:00", "timeZone": "PST"}}, "time"),
        ({"start": EVENT["end"], "end": EVENT["start"]}, "range"),
        ({"start": {"dateTime": "2026-03-01T00:00:00Z", "timeZone": "UTC"}}, "time"),
        ({"body": "Agenda"}, "event"),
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


def test_team_calendars(monkeypatch, request):
    from test_graph_access import APP

    scope = {"group_id": OWNER}
    settings = {"app": APP}
    known, views, calls = {}, {}, []
    alice, bob = USERS.values()
    members = [
        graph_object(
            "user", id=uid, accountEnabled=True, userType="Member", mail=f"{name}@example.org"
        )
        for name, uid in USERS.items()
    ]
    members.extend(
        graph_object(kind) for kind in ("group", "device", "servicePrincipal", "orgContact")
    )
    members.extend(
        [members[0] | {"userType": "Guest"}, members[0] | {"userPrincipalName": "x#EXT#@org"}]
    )
    groups = iter(())
    today = datetime.now(UTC).date()
    event = EVENT | {
        "start": midnight(today),
        "end": midnight(today + timedelta(days=1)),
        "subject": "東京\ud800",
        "body": {"content": "Zlín\udfff"},
    }

    class Graph(JsonHandler):
        def do_POST(self):
            self.send_json(views.pop("login", 200), {"access_token": "app", "expires_in": 3600})

        def do_GET(self):
            url = urlsplit(self.path)
            if url.path == f"/v1.0/groups/{OWNER}/members":
                return self.send_json(200, {"value": next(groups, members)})
            uid = url.path.split("/")[3]
            if "$skip" in parse_qs(url.query):
                return self.send_json(403, {})
            view = views.get(uid, {"value": [event]})
            if isinstance(view, list):
                view = view.pop(0)
            if view == "refuse_refresh":
                views["login"] = 400
                return self.send_json(401, {})
            if isinstance(view, int):
                return self.send_json(view, {})
            self.send_json(200, view)

    server = Serving(Graph)
    request.addfinalizer(server.close)
    send = requests.Session.send

    def loopback(session, req, **kwargs):
        url = urlsplit(req.url)
        calls.append(url.path)
        if req.method == "POST":
            assert (
                req.url == f"https://login.microsoftonline.com/{APP['tenant_id']}/oauth2/v2.0/token"
            )
            assert "Authorization" not in req.headers
        else:
            assert (
                url.netloc == "graph.microsoft.com" and req.headers["Authorization"] == "Bearer app"
            )
            if url.path != f"/v1.0/groups/{OWNER}/members":
                uid = url.path.split("/")[3]
                assert url.path == f"/v1.0/users/{uid}/calendar/calendarView"
                query = parse_qs(url.query)
                if "$skip" not in query:
                    for field, days in [
                        ("startDateTime", -scope.get("since_days", 90)),
                        ("endDateTime", 365),
                    ]:
                        expected = datetime.now(UTC) + timedelta(days=days)
                        actual = datetime.fromisoformat(query[field][0])
                        assert abs((actual - expected).total_seconds()) < 10
        req.url = server.endpoint + req.path_url
        kwargs["proxies"] = {}
        return send(session, req, **kwargs)

    monkeypatch.setattr(requests.Session, "send", loopback)
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    monkeypatch.setenv("FYRR_TEST_APP", "synthetic")

    def source(readers=()):
        return scan("outlook-calendar", settings, scope, known, readers=readers)

    def changes(reader=None):
        return [
            r for batch in (reader or source()).content(None) for r in batch.changes.to_pylist()
        ]

    def grants():
        return {
            g.root_id: g.readers for batch in source().permissions(None) for g in batch.documents
        }

    def listing():
        return {root for batch in source().listing(None) for root in batch.root_ids}

    for invalid in (
        {"group_id": "bad"},
        {"since_days": 0},
        {"since_days": 366},
        *({k: v} for k, v in SCOPE.items()),
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope | invalid)
    with pytest.raises(ConfigError):
        Scope.parse(SCOPE | {"since_days": 1})
    with pytest.raises(ConfigError, match="sync"):
        list(source(("grp:all",)).content(None))
    with pytest.raises(ConfigError, match="app"):
        scan("outlook-calendar", {"access_token": {"env": "TOKEN"}}, scope, {}, readers=())
    assert not calls
    a, b = [f"outlook-calendar:{uid}:primary:E1" for uid in (alice, bob)]
    ar, br = [(f"usr:graph:graph.microsoft.com:{uid}",) for uid in (alice, bob)]
    rows = changes()
    assert len(calls) == 5
    for row in rows:
        assert not row["readers"] and row["sections"][0]["text"].startswith("東京?\n")
        assert row["sections"][0]["text"].endswith("Zlín?")
        known[row["root_id"]] = row["source_revision"]
    assert known.keys() == listing() == {a, b}
    calls.clear()
    assert grants() == {a: ar, b: br} and len(calls) == 7
    assert not changes()
    # One successful walk cannot prove access after a refusal on the other.
    for pair in ([403, {"value": [event]}], [{"value": [event]}, 403]):
        views[alice] = pair
        assert grants() == {a: (), b: br}
    views[alice] = {"value": [event | {"changeKey": "v2"}]}
    assert grants() == {a: (), b: br}
    assert [r["root_id"] for r in changes()] == [a]
    views.clear()
    assert {u.id for u in next(source().members(None)).users} == {ar[0][4:], br[0][4:]}
    for run in (changes, grants, listing):
        groups = iter([members, []])
        with pytest.raises(ValueError, match="outlook_group_changed"):
            run()
    scope["since_days"] = 7
    for change in (
        {"sensitivity": "private"},
        {"sensitivity": "personal"},
        {"sensitivity": "confidential"},
        {"isDraft": True},
        {"isCancelled": True},
        {"start": midnight(today - timedelta(days=9)), "end": midnight(today - timedelta(days=8))},
        {
            "start": midnight(today + timedelta(days=366)),
            "end": midnight(today + timedelta(days=367)),
        },
    ):
        views[alice] = {"value": [event | change]}
        assert grants() == {a: (), b: br}
        assert [(r["op"], r["root_id"]) for r in changes()] == [("delete", a)]
    views.clear()
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 5)
        with pytest.raises(ValueError, match="request_limit"):
            grants()
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_ENTRIES", len(members))
        # Exceed the shared limit on Bob's calendar, then on Alice's first page alone.
        for count in (len(members), len(members) + 1):
            patch.setitem(views, alice, {"value": [event | {"id": str(i)} for i in range(count)]})
            with pytest.raises(ValueError, match="document_limit"):
                changes()
    departed = f"outlook-calendar:{OWNER}:primary:E1"
    known[departed] = "old"

    def partial(uid):
        link = f"https://graph.microsoft.com/v1.0/users/{uid}/calendar/calendarView?$skip=1"
        return {"value": [event], "@odata.nextLink": link}

    bad = event | {"id": "bad"}
    for failure in (
        401,
        403,
        404,
        500,
        "refuse_refresh",
        {"value": [event, bad | {"webLink": None}]},
        {"value": [event, bad | {"subject": "bad\0title"}]},
        {"value": [event, event | {"id": "x" * MAX_ID_BYTES}]},
        {"value": [event, bad | {"webLink": event["webLink"] + "x" * MAX_URI_BYTES}]},
        {"value": [event, bad | {"isDraft": 0}]},
        {"value": [event, bad | {"sensitivity": None}]},
        {"value": [event | {"changeKey": "\ud800"}]},
        {"value": [event], "@odata.count": 2},
        partial(alice),
        partial(bob),
    ):
        views[alice] = failure
        calls.clear()
        assert grants() == {a: (), b: br, departed: ()}
        if failure == partial(bob):
            assert calls.count(f"/v1.0/users/{bob}/calendar/calendarView") == 2
        assert listing() == {a, b}
        assert [r["root_id"] for r in changes()] == [departed]
    views[bob] = {"value": [event | {"changeKey": "v2"}]}
    reader = source()
    assert [r["root_id"] for r in changes(reader)] == [b, departed]
    assert reader._unread_counts() == {"unreadable": 1}
    views.clear()
    with monkeypatch.context() as patch:
        complete = members[0].copy()
        patch.delitem(members[0], "userType")
        calls.clear()
        assert grants() == {a: (), b: br, departed: ()} and listing() == {a, b}
        assert [r["root_id"] for r in changes()] == [departed]
        assert f"/v1.0/users/{alice}/calendar/calendarView" not in calls
        groups = iter([[complete, *members[1:]], members])
        with pytest.raises(ValueError, match="outlook_group_changed"):
            grants()
    for key, value in (("accountEnabled", None), ("userType", None), ("userType", "unknown")):
        with monkeypatch.context() as patch:
            patch.setitem(members[0], key, value)
            assert grants() == {a: (), b: br, departed: ()} and listing() == {a, b}
    members.pop(0)
    members[0]["accountEnabled"] = False
    assert grants() == {a: (), b: (), departed: ()} and not listing()
