"""Salesforce collection retrieval through HTTP, provider discovery and Arrow."""

import json
import sys
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs

import jsonschema
import pytest
from fake_http import JsonHandler, Serving
from requests.adapters import HTTPAdapter

from fyrr_connectors import _http, _snapshot, _snapshot_http, host, runtime, testkit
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
ACCOUNT = {"object_name": "Account", "fields": FIELDS}
CASE = {"object_name": "Case", "fields": ["Subject"], "where": "IsClosed = false"}
MULTI = {"objects": [ACCOUNT, CASE]}
TICKET = {"attributes": {"type": "Case"}, "Id": "500000000000001AAA", "Subject": "Help"}
ACCOUNTS = "SELECT Id, Name, Score__c, Active__c FROM Account"
CASES = "SELECT Id, Subject FROM Case WHERE IsClosed = false"
MORE = "/services/data/v64.0/query/locator-1"
DENIED = (403, [{"errorCode": "INSUFFICIENT_ACCESS"}])
LIMIT = (403, [*DENIED[1], {"errorCode": "REQUEST_LIMIT_EXCEEDED"}])
FIRST_ROOT, SECOND_ROOT = [f"salesforce:Account:{key}" for key in (IDS[0], IDS[2])]
TICKET_ROOT = "salesforce:Case:" + TICKET["Id"]


def page(*records, **extra):
    return 200, {"records": records, "done": True, "totalSize": len(records), **extra}


START = page(RECORD, totalSize=2, done=False, nextRecordsUrl=MORE)
END = page(SECOND, totalSize=2)


def identity(name):
    return {"user_id": USERS[name], "organization_id": "00D000000000001EAA", "active": True}


@pytest.fixture
def salesforce(monkeypatch):
    identities = {name: identity(name) for name in USERS}
    for name in USERS:
        monkeypatch.setenv("FYRR_TEST_" + name.upper(), name)
    views = {"primary": (200, FULL), "calls": []}

    class Handler(JsonHandler):
        def user(self):
            return self.headers["Authorization"].removeprefix("Bearer ")

        def do_GET(self):
            if self.path == INFO:
                user = self.user()
                return self.send_json(*views.get((user, INFO), (200, identities[user])))
            path, _, query = self.path.partition("?")
            if path == "/services/data/v64.0/query":
                [path] = parse_qs(query)["q"]
            views["calls"].append((self.user(), path))
            answer = views.get((self.user(), path), (400, {}))
            self.send_json(*(answer.pop(0) if isinstance(answer, list) else answer))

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
        {"fields": ["Owner.Name"]},
        {"fields": ["Name FROM Account"]},
        {"query": "SELECT Id FROM Contact"},
    ]
    schema = jsonschema.Draft202012Validator(Scope.json_schema())
    for valid in (SCOPE, MULTI, {"objects": [CASE | {"where": "Subject = 'Waiting for 東京'"}]}):
        assert schema.is_valid(valid)
        Scope.parse(valid)
    unsafe = (
        " ",
        "x\n",
        "x\x00",
        "x; y",
        "x --",
        "Subject = 'open",
        "x LIMIT 1",
        "x FOR UPDATE",
        "x IN (SELECT Id FROM Case)",
    )
    for invalid in (
        {},
        {"objects": []},
        {"objects": [ACCOUNT, ACCOUNT]},
        *(MULTI | {key: value} for key, value in SCOPE.items()),
        *(
            {"objects": [CASE | change]}
            for change in (
                {"object_name": "Bad.Name"},
                {"fields": ["Owner.Name"]},
                {"fields": ["Id"]},
                *({"where": w} for w in unsafe),
            )
        ),
        *({**SCOPE, **case} for case in cases),
    ):
        assert not schema.is_valid(invalid)
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
    # JSON Schema uniqueItems cannot compare just an API name or fold case.
    for invalid in (
        SCOPE | {"fields": ["name", "Name"]},
        {"objects": [ACCOUNT, CASE | {"object_name": "account"}]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)


@pytest.fixture
def queries(salesforce):
    settings, views, _ = salesforce
    settings["profiles"] = [
        {"user_id": USERS[name], "access_token": {"env": "FYRR_TEST_" + name.upper()}}
        for name in ("alice", "bob")
    ]
    for user in USERS:
        views[user, ACCOUNTS] = START
        views[user, MORE] = END
        views[user, CASES] = page(TICKET)

    def scan(known=None):
        known = known or {}
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            dict(
                source_id="sales",
                provider="salesforce",
                settings=settings,
                scope=MULTI,
                permissions="sync",
                limits=asdict(testkit.DEFAULT_LIMITS),
            ),
            revision_view=(lambda roots: known, lambda: next(chunks, [])),
        )

    return scan, views


def test_query_walk(queries, salesforce):
    scan, views = queries
    settings, _, _ = salesforce
    # The same fields give the exact same rows as the collection POST.
    views["primary", ACCOUNTS] = page(
        RECORD, totalSize=2, done=False, nextRecordsUrl=settings["api_endpoint"] + MORE
    )
    rows = testkit.run_sync(
        "salesforce", "content", settings=settings, scope=MULTI, readers=["grp:sales"]
    ).documents[0]["body"]["changes"]
    assert rows[:2] == fixed(salesforce, "content")["changes"]
    assert rows[2]["root_id"] == TICKET_ROOT and rows[2]["sections"][0]["text"] == "Subject: Help"
    assert views["calls"] == [("primary", key) for key in (ACCOUNTS, MORE, CASES)]
    views["primary", CASES] = page()
    known = {
        r["root_id"]: r["source_revision"] for r in next(scan().content(None)).changes.to_pylist()
    }
    views["primary", CASES] = page(TICKET)
    views["primary", ACCOUNTS] = [page(RECORD), START]
    [added] = [r for b in scan(known).content(None) for r in b.changes.to_pylist()]
    assert added["root_id"] == TICKET_ROOT and added["op"] == "upsert"
    known[TICKET_ROOT] = added["source_revision"]
    views["primary", ACCOUNTS] = DENIED
    views["primary", CASES] = page()
    source = scan(known)
    views["calls"].clear()
    [removed] = next(source.content(None)).changes.to_pylist()
    assert removed["op"] == "delete" and removed["root_id"] == TICKET_ROOT
    assert views["calls"] == [("primary", ACCOUNTS), ("primary", CASES)] * 2
    assert source._unread_counts() == {"forbidden": 1}
    assert set(next(scan(known).listing(None)).root_ids) == {FIRST_ROOT, SECOND_ROOT}


def test_incomplete_query(queries, salesforce):
    scan, views = queries
    origin = salesforce[0]["api_endpoint"]
    known = {TICKET_ROOT: "old"}
    for url in (
        "https://other.invalid" + MORE,
        "//other.invalid" + MORE,
        origin.replace("http:", "https:") + MORE,
        "/services/oauth2/userinfo",
        "/services/data/../other",
        "/services/data/%2e%2e/other",
        "/services/data/\\other",
    ):
        views["primary", ACCOUNTS] = page(RECORD, done=False, totalSize=2, nextRecordsUrl=url)
        views["calls"].clear()
        with pytest.raises(ValueError, match="invalid_page"):
            next(scan(known).listing(None))
        assert views["calls"] == [("primary", ACCOUNTS)]
    views["primary", ACCOUNTS] = START
    views["primary", CASES] = page()
    for reply, code in (
        ((400, {}), "http_failure"),
        (DENIED, "http_failure"),
        (LIMIT, "salesforce_daily_rate_limited"),
        (page(), "invalid_page"),
        (page(RECORD, totalSize=2), "invalid_snapshot"),
        (page(SECOND, totalSize=2, done=False), "invalid_page"),
    ):
        views["primary", MORE] = [END, reply]
        changes = []
        with pytest.raises((ValueError, _http.ApiError), match=code):
            for batch in scan(known).content(None):
                changes.extend(batch.changes.to_pylist())
        assert changes and all(row["op"] == "upsert" for row in changes)


def check_reader_denials(scan, known, views, account, monkeypatch, subtests):
    # Bob lost the first record. Alice's failure must not block that revocation.
    alice, bob = (f"usr:profile:sales:{USERS[user]}" for user in ("alice", "bob"))
    info = ("alice", INFO)
    for key, response in (
        (info, (403, b"Bad_OAuth_Token")),
        (info, (403, [{"errorCode": "API_DISABLED_FOR_ORG"}])),
        (info, (404, {})),
        (account, (400, [{"errorCode": "INVALID_FIELD"}])),
        (account, (400, [{"errorCode": "INVALID_TYPE"}])),
        (account, (401, {})),
        (account, (403, b"<html>Forbidden</html>")),
        (account, (404, {})),
    ):
        with subtests.test(key=key, response=response), monkeypatch.context() as patch:
            patch.setitem(views, key, response)
            expected = {FIRST_ROOT: (), SECOND_ROOT: (bob,)}
            if TICKET_ROOT in known:
                expected[TICKET_ROOT] = (alice,) if key == account and response[0] != 401 else ()
            grants = next(scan(known).permissions(None)).documents
            assert {g.root_id: g.readers for g in grants} == expected
            users = next(scan(known).members(None)).users
            assert [u.id for u in users] == (
                [alice[4:], bob[4:]] if expected.get(TICKET_ROOT) else [bob[4:]]
            )
    for key in (info, account):
        with monkeypatch.context() as patch:
            patch.setitem(views, key, LIMIT)
            for kind in ("permissions", "members"):
                with pytest.raises(ValueError, match="salesforce_daily_rate_limited"):
                    next(scan(known).run(kind, None))


def test_query_readers(queries, monkeypatch, subtests):
    scan, views = queries
    known = {
        r["root_id"]: r["source_revision"] for r in next(scan().content(None)).changes.to_pylist()
    }
    alice, bob = (f"usr:profile:sales:{USERS[user]}" for user in ("alice", "bob"))
    views["bob", ACCOUNTS] = page(RECORD | {"Score__c": None}, SECOND)
    views["bob", CASES] = page()
    check_reader_denials(scan, known, views, ("alice", ACCOUNTS), monkeypatch, subtests)
    views["alice", ACCOUNTS] = DENIED
    grants = next(scan(known).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        FIRST_ROOT: (),
        SECOND_ROOT: (bob,),
        TICKET_ROOT: (alice,),
    }
    assert [u.id for u in next(scan(known).members(None)).users] == [alice[4:], bob[4:]]
    views["primary", CASES] = DENIED
    assert [g.readers for g in next(scan(known).permissions(None)).documents] == [(), (bob,), ()]
    assert [u.id for u in next(scan(known).members(None)).users] == [bob[4:]]


@pytest.mark.parametrize("kind", ["content", "reconcile", "permissions", "members"])
def test_query_failure_aborts(queries, kind, monkeypatch):
    scan, views = queries
    known = {TICKET_ROOT: "old"}

    def fails(code):
        batches = []
        with pytest.raises((ValueError, _http.ApiError), match=f"^{code}$"):
            for batch in scan(known).run(kind, None):
                batches.append(batch)
        assert not batches

    views["primary", ACCOUNTS] = LIMIT
    fails("salesforce_daily_rate_limited")
    assert views["calls"] == [("primary", ACCOUNTS)]
    if kind in ("permissions", "members"):
        views["primary", ACCOUNTS] = page()
        monkeypatch.setattr(_http.time, "sleep", lambda _: None)
        for response, code in (
            ((400, [{"errorCode": "MALFORMED_QUERY"}]), "http_failure"),
            ((429, {}, {"Retry-After": "0"}), "rate_limited"),
            ((503, {}), "transient_failure"),
        ):
            views["alice", ACCOUNTS] = response
            fails(code)
        views["alice", ACCOUNTS] = START
        for response in ((400, [{"errorCode": "INVALID_FIELD"}]), (401, {}), DENIED, (404, {})):
            views["alice", MORE] = response
            fails("http_failure")
        views["alice", MORE] = END
        monkeypatch.setattr(_snapshot, "MAX_ENTRIES", 1)
        fails("document_limit")
        monkeypatch.setattr(_http, "MAX_PAGES", 5)
        fails("request_limit")


def test_personal_records_and_fields(salesforce, monkeypatch, subtests):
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
    for primary, personal, indexed in product(complete, (*complete, "denied"), published):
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
    views["primary"] = states["full"]
    for response, code in (
        (states["short"], "salesforce_collection_invalid"),
        (states["partial"], "http_failure"),
        (states["missing field"], "salesforce_record_invalid"),
    ):
        views["alice"] = response
        with pytest.raises(ValueError, match=code):
            next(scan(known).permissions(None))
    views["alice"] = states["full"]
    check_reader_denials(scan, known, views, "alice", monkeypatch, subtests)
    for change in (
        {"user_id": USERS["primary"]},
        {"user_id": USERS["bob"]},
        {"organization_id": "00D000000000002EAA"},
        {"active": False},
    ):
        with monkeypatch.context() as patch:
            patch.setitem(identities, "alice", {**identities["alice"], **change})
            assert [g.readers for g in next(scan(known).permissions(None)).documents] == [
                (),
                (bob,),
            ]
    with (
        monkeypatch.context() as patch,
        pytest.raises(ValueError, match="salesforce_identity_invalid"),
    ):
        patch.setitem(identities["alice"], "partial", True)
        next(scan(known).permissions(None))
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
            replies.append((api, b"marker-api"))
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            list(runtime.open_connector(source).listing(None))
        report = host._failure(failure.value)
        assert len(calls) == (2 if api else 1) and report["cause"] == cause
        if api == 403:
            assert report["code"] == "http_failure" and failure.value.status == 403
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
