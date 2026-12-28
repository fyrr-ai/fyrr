"""Salesforce collection retrieval through HTTP, provider discovery and Arrow."""

import json
import sys
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs

import pytest
from fake_http import JsonHandler, Serving
from requests.adapters import HTTPAdapter

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.salesforce.config import Scope, Settings

INFO = "/services/oauth2/userinfo"
OBJECTS = "/services/data/v64.0/composite/sobjects/Account"
IDS = [f"001{i:012}AAA" for i in range(3)]
FIELDS = ["Name", "Score__c", "Active__c"]
SCOPE = {"object_name": "Account", "record_ids": IDS, "fields": FIELDS}
RECORD = {
    "attributes": {"type": "Account", "url": "https://untrusted.invalid/"},
    "Id": IDS[0],
    "Name": "東京 🦊",
    "Score__c": 0,
    "Active__c": False,
}


USERS = {name: f"005{i:012}AAA" for i, name in enumerate(("primary", "alice", "bob"))}
SECOND = {**RECORD, "Id": IDS[2], **dict.fromkeys(FIELDS)}
FULL = [RECORD, None, SECOND]


def identity(name):
    return {"user_id": USERS[name], "organization_id": "00D000000000001EAA", "active": True}


@pytest.fixture
def salesforce(monkeypatch):
    identities = {name: identity(name) for name in USERS}
    for name in USERS:
        monkeypatch.setenv("FYRR_TEST_" + name.upper(), name)
    views = {"primary": (200, FULL)}

    class Handler(JsonHandler):
        def user(self):
            return self.headers["Authorization"].removeprefix("Bearer ")

        def do_GET(self):
            if self.path != INFO:
                return self.send_json(400, {})
            self.send_json(200, identities[self.user()])

        def do_POST(self):
            if self.path != OBJECTS or json.loads(self.read_body()) != {
                "ids": IDS,
                "fields": ["Id", *FIELDS],
            }:
                return self.send_json(400, {})
            self.send_json(*views.get(self.user(), (403, {})))

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_TEST_PRIMARY"}}
        yield settings, views, identities


def fixed(salesforce, kind):
    settings, _, _ = salesforce
    return testkit.run_sync(
        "salesforce", kind, settings=settings, scope=SCOPE, readers=["grp:sales"]
    ).documents[0]["body"]


def test_selected_records_and_fields(salesforce):
    settings, _, _ = salesforce
    endpoint = settings["api_endpoint"]
    row, fallback = fixed(salesforce, "content")["changes"]
    assert row["root_id"] == f"salesforce:Account:{IDS[0]}"
    assert row["readers"] == ["grp:sales"]
    assert row["metadata"] == {
        "title": "Name: 東京 🦊",
        "source_uri": f"{endpoint}/{IDS[0]}",
        "source_type": "salesforce-record",
        "project": "Account",
        "labels": [],
    }
    assert row["sections"][0]["text"] == "Name: 東京 🦊\n\nScore__c: 0\nActive__c: False"
    assert fallback["sections"][0]["text"] == IDS[2]
    listing = fixed(salesforce, "reconcile")
    assert listing["root_ids"] == [row["root_id"], fallback["root_id"]]


@pytest.mark.parametrize(
    ("response", "error"),
    [
        ({"records": [], "done": True, "totalSize": 0}, "collection"),
        ([RECORD], "collection"),
        ([None, False, None], "record"),
        ([RECORD, None, RECORD], "record"),
        ([{**RECORD, "Id": "001000000000099AAA"}, None, None], "record"),
        ([{**RECORD, "attributes": {"type": "Contact"}}, None, None], "record"),
        ([{**RECORD, "Private__c": "private"}, None, None], "record"),
        ([{k: v for k, v in RECORD.items() if k != "Name"}, None, None], "record"),
        ([{**RECORD, "Score__c": {"private": 1}}, None, None], "field"),
        ([{**RECORD, "Name": float("inf")}, None, None], "field"),
    ],
)
def test_invalid_collection_aborts_listing(salesforce, response, error):
    _, views, _ = salesforce
    views["primary"] = (200, response)
    with pytest.raises(ValueError, match=f"^salesforce_{error}_invalid$"):
        fixed(salesforce, "reconcile")


def test_scope():
    cases: list[dict[str, object]] = [
        {"object_name": "../Account"},
        {"record_ids": []},
        {"record_ids": IDS * 2},
        {"record_ids": [IDS[0][:-1] + "'"]},
        {"fields": []},
        {"fields": ["Id"]},
        {"fields": ["name", "Name"]},
        {"fields": ["Owner.Name"]},
        {"fields": ["Name FROM Account"]},
        {"query": "SELECT Id FROM Contact"},
    ]
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})


def test_personal_records_and_fields(salesforce, monkeypatch):
    settings, views, identities = salesforce
    profiles = [
        {"user_id": USERS[name], "access_token": {"env": "FYRR_TEST_" + name.upper()}}
        for name in ("alice", "bob")
    ]
    settings["profiles"] = profiles
    source = {
        "source_id": "sales",
        "provider": "salesforce",
        "permissions": "sync",
        "settings": settings,
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    states = {
        "full": (200, FULL),
        "changed": (200, [{**RECORD, "Score__c": None}, None, SECOND]),
        "absent": (200, [None, None, SECOND]),
        "short": (200, [RECORD, None]),
        "partial": (206, FULL),
        "missing field": (200, [RECORD, None, {"Id": IDS[2]}]),
        "denied": (403, {}),
    }
    revisions = {}
    for state in ("full", "changed"):
        views["primary"] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
    first, second = [f"salesforce:Account:{key}" for key in (IDS[0], IDS[2])]
    assert revisions["full"][first] != revisions["changed"][first]
    assert revisions["full"][second] == revisions["changed"][second]
    published = {**revisions, "stale": {first: "old", second: "old"}}
    views["bob"] = states["absent"]
    alice, bob = (f"usr:profile:sales:{USERS[user]}" for user in ("alice", "bob"))

    # Only the first record changes. A failed collection proves neither record.
    complete = ("full", "changed", "absent")
    for primary, personal, indexed in product(complete, states, published):
        views["primary"], views["alice"] = states[primary], states[personal]
        known = published[indexed]
        grants = next(scan(known).permissions(None)).documents
        expected = {
            first: (alice,) if primary == personal == indexed else (),
            second: () if indexed == "stale" else (alice, bob) if personal in complete else (bob,),
        }
        assert {g.root_id: g.readers for g in grants} == expected
        for g in grants:
            prefix = f"fyrr:proof:v1:{known[g.root_id]}:"
            assert g.permission_revision.startswith(prefix) == bool(g.readers)

    known = revisions["full"]
    views["primary"] = views["alice"] = states["full"]
    for change in (
        {"user_id": USERS["primary"]},
        {"user_id": USERS["bob"]},
        {"organization_id": "00D000000000002EAA"},
        {"active": False},
        {"partial": True},
    ):
        with monkeypatch.context() as patch:
            patch.setitem(identities, "alice", {**identities["alice"], **change})
            assert [g.readers for g in next(scan(known).permissions(None)).documents] == [
                (),
                (bob,),
            ]
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", USERS["primary"])
        patch.setitem(identities, "alice", identities["primary"])
        assert [u.id for u in next(scan(known).members(None)).users] == [bob[4:]]
    for key, value, reason in (
        ("user_id", "alice", "Salesforce user ID"),
        ("user_id", USERS["bob"], "duplicate user ID"),
        ("access_token", settings["access_token"], "dedicated token"),
    ):
        with monkeypatch.context() as patch, pytest.raises(ConfigError, match=reason):
            patch.setitem(profiles[0], key, value)
            scan(known)
    with monkeypatch.context() as patch, pytest.raises(ConfigError, match="dedicated token"):
        patch.setenv("FYRR_TEST_ALICE", "primary ")
        next(scan(known).permissions(None))
    views["primary"] = states["short"]
    with pytest.raises(ValueError, match="salesforce_collection_invalid"):
        next(scan(known).permissions(None))
    source["limits"]["max_rows"] = 1
    views["primary"] = states["missing field"]
    with pytest.raises(ValueError, match="salesforce_record_invalid"):
        next(scan({}).content(None))
    views["primary"] = states["absent"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == first
    profiles.clear()
    assert not any(g.readers for b in scan(known).permissions(None) for g in b.documents)


@pytest.fixture
def app(monkeypatch, caplog, capsys):
    caplog.set_level("DEBUG")
    origin = "https://example.my.salesforce.com"
    secret = "marker-app+&="
    monkeypatch.setenv("SECRET", secret)
    monkeypatch.setenv("ALICE", "marker-alice")
    monkeypatch.setenv("BOB", "marker-bob")
    settings = dict(
        api_endpoint=origin,
        app=dict(client_id="client", client_secret={"env": "SECRET"}),
        profiles=[
            {"user_id": USERS[name], "access_token": {"env": name.upper()}}
            for name in ("alice", "bob")
        ],
    )
    source = dict(
        provider="salesforce",
        source_id="sales",
        permissions="sync",
        settings=settings,
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    now = 0
    calls, logins, replies = [], [], []
    send = HTTPAdapter.send
    reply = None

    class Handler(JsonHandler):
        def do_POST(self):
            self.read_body()
            self.send_json(*reply)

        def do_GET(self):
            self.send_json(*reply)

    def route(adapter, request, **kwargs):
        nonlocal now, reply
        assert request.url.startswith(origin + "/")
        assert "Cookie" not in request.headers
        auth = request.headers.get("Authorization")
        path = request.url.removeprefix(origin)
        calls.append((path, auth))
        if path == TOKEN:
            assert request.method == "POST" and auth is None
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert parse_qs(request.body) == {
                "grant_type": ["client_credentials"],
                "client_id": ["client"],
                "client_secret": [secret],
            }
            status, body = logins.pop(0)
        else:
            assert secret not in str((request.headers, request.body))
            if path == INFO:
                assert request.method == "GET"
                now += 95
            else:
                assert path == OBJECTS and request.method == "POST"
                assert json.loads(request.body) == {"ids": IDS, "fields": ["Id", *FIELDS]}
            status, body = replies.pop(0)
        reply = (
            status,
            body,
            {"Location": "https://other.example/", "Set-Cookie": "sid=marker-cookie; Path=/"},
        )
        local = request.copy()
        local.url = server.endpoint
        return send(adapter, local, **(kwargs | {"proxies": {}}))

    monkeypatch.setattr(HTTPAdapter, "send", route)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    with Serving(Handler) as server:
        yield source, calls, logins, replies
    assert "marker-" not in str([r.getMessage() for r in caplog.get_records("call")]) + "".join(
        capsys.readouterr()
    )


TOKEN = "/services/oauth2/token"
FIRST = {
    "access_token": "00D!marker-first",
    "token_type": "bEaReR",
    "instance_url": "https://other.example",
}
NEXT = {"access_token": "00D!marker-next"}


@pytest.mark.parametrize("path", [INFO, OBJECTS])
def test_app_renewal(app, path):
    source, calls, logins, replies = app
    for status in (200, 401):
        calls.clear()
        logins[:] = [(200, FIRST), (200, NEXT)]
        replies[:] = [
            (401, {"error": "marker-expired"}),
            (status, identity("primary") if path == INFO else FULL),
        ]
        scan = runtime.open_connector(source)
        if path == INFO:
            run = scan.members(None)
            if status == 200:
                replies.extend([(200, FULL), (401, {}), (401, {})])
                replies.extend([(200, identity("primary")), (200, FULL), (401, {}), (401, {})])
        else:
            run = scan.content(None)
        if status == 401:
            with pytest.raises(ValueError) as failure:
                list(run)
            assert host._failure(failure.value)["cause"] == "credential_refused"
        elif path == INFO:
            assert not next(run).users
        else:
            [batch] = run
            assert batch.changes.num_rows == 2 and "marker-" not in str(
                (batch.changes, batch.cursor)
            )
        assert calls[:4] == [
            (TOKEN, None),
            (path, "Bearer 00D!marker-first"),
            (TOKEN, None),
            (path, "Bearer 00D!marker-next"),
        ]
        assert not logins and not replies


def test_app_profiles(app, monkeypatch):
    source, calls, logins, replies = app
    logins[:] = [(200, FIRST | {"expires_in": 100}), (200, NEXT)]
    replies[:] = [
        (200, identity("primary")),
        (200, FULL),
        (401, {}),
        (200, identity("bob")),
        (200, FULL),
    ] * 2
    [batch] = runtime.open_connector(source).members(None)
    assert [u.id for u in batch.users] == [f"profile:sales:{USERS['bob']}"]
    primary = "Bearer 00D!marker-next"
    readers = [
        (INFO, "Bearer marker-alice"),
        (INFO, "Bearer marker-bob"),
        (OBJECTS, "Bearer marker-bob"),
    ]
    assert calls == [
        (TOKEN, None),
        (INFO, "Bearer 00D!marker-first"),
        (TOKEN, None),
        (OBJECTS, primary),
        *readers,
        (INFO, primary),
        (OBJECTS, primary),
        *readers,
    ]
    monkeypatch.setenv("ALICE", "marker-app+&=")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(runtime.open_connector(source).members(None))
    source["settings"]["profiles"][0]["access_token"] = {"env": "SECRET"}
    with pytest.raises(ConfigError, match="dedicated token"):
        runtime.open_connector(source)


def test_app_failures(app, subtests):
    source, calls, logins, replies = app
    for login, api, cause in [
        (307, None, "other"),
        (400, None, "credential_refused"),
        (401, None, "credential_refused"),
        (403, None, "permission_missing"),
        (429, None, "rate_limited"),
        (503, None, "other"),
        (200, 307, "other"),
        (200, 403, "permission_missing"),
    ]:
        calls.clear()
        logins.append((login, FIRST if api else {"error": "marker-login"}))
        if api:
            replies.append((api, {"error": "marker-api"}))
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            list(runtime.open_connector(source).listing(None))
        report = host._failure(failure.value)
        assert len(calls) == (2 if api else 1) and report["cause"] == cause
        assert (report["code"] == "salesforce_token_refused") == (login in (400, 401))
        assert "marker-" not in str((failure.value, report))
    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(FIRST).encode(),
        [],
        {},
        FIRST | {"error": "marker-error"},
        *(FIRST | {"access_token": v} for v in ("", "bad token", "bad\r\nheader", None)),
        *(FIRST | {"token_type": v} for v in ("Basic", "", None, 1)),
        b'{"access_token":"","access_token":"synthetic"}',
        b'{"access_token":"synthetic","extra":{"a":1,"a":2}}',
        *(FIRST | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5, None)),
    ):
        with subtests.test():
            logins.append((200, body))
            with pytest.raises(ValueError, match=r"^salesforce_token_invalid$") as failure:
                list(runtime.open_connector(source).content(None))
            assert "marker-" not in str((failure.value, host._failure(failure.value)))
    settings = source["settings"]
    origin = settings["api_endpoint"]
    for login in ({}, {"app": settings["app"], "access_token": {"env": "KEY"}}):
        with pytest.raises(ConfigError, match="exactly one"):
            Settings.parse({"api_endpoint": origin, **login})
    for other in (
        "http://127.0.0.1",
        "https://login.salesforce.com",
        origin + ".other.test",
        origin + ":443",
    ):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse(settings | {"api_endpoint": other})
    Settings.parse(settings | {"api_endpoint": "https://example--dev.sandbox.my.salesforce.com"})


if __name__ == "__main__":
    calls = []

    class Handler(JsonHandler):
        def user(self):
            token = self.headers.get("Authorization", "").removeprefix("Bearer ")
            calls.append(token)
            return token

        def do_GET(self):
            token = self.user()
            if self.path != INFO or token not in ("synthetic", "alice"):
                return self.send_json(401, {})
            self.send_json(200, identity("primary" if token == "synthetic" else token))

        def do_POST(self):
            if self.path == "/fake/request_log":
                result = {"total": len(calls), "personal": calls.count("alice")}
                calls.clear()
                return self.send_json(200, {"result": result})
            if self.path != OBJECTS or json.loads(self.read_body()) != {
                "ids": IDS[:1],
                "fields": ["Id", "Name"],
            }:
                return self.send_json(400, {})
            token = self.user()
            if token in ("synthetic", "alice"):
                return self.send_json(200, [{k: RECORD[k] for k in ("Id", "attributes", "Name")}])
            status = {"denied-marker": 403, "limited-marker": 429}
            self.send_json(status.get(token, 401), {"error": "response-marker"})

    with Serving(Handler) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
