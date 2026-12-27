"""Azure DevOps REST through installed provider discovery, HTTP and Arrow."""

import json
import sys
from base64 import b64encode
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from requests.adapters import HTTPAdapter
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors.azure_devops.config import Scope, Settings
from fyrr_connectors.config import ConfigError

BASE = {"organization": "fyrr", "project": "Ops team"}
ID = "11111111-1111-4111-8111-111111111111"
API = "/fyrr/Ops%20team/_apis"
PROJECT = "/fyrr/_apis/projects/Ops%20team"
WIKI_API = f"{API}/wiki/wikis/{ID}"
REPO_API = f"{API}/git/repositories/{ID}"
WIKI = {"wiki_id": ID, "paths": ["/Přehled"]}
GIT = {"repository_id": ID, "paths": ["/Guide.md"]}
WORK = {"work_item_ids": [42]}
FILE = {
    "path": "/Guide.md",
    "content": "# Read me 🦊",
    "gitObjectType": "blob",
    "contentMetadata": {"isBinary": False},
}
FIELDS = {
    "System.Title": "Výpadek",
    "System.TeamProject": "Ops team",
    "System.State": "Open",
    "System.Description": "<p>Déjà &amp; 東京</p>",
}
ITEMS = {"count": 1, "value": [{"id": 42, "fields": FIELDS}]}


def basic(pat):
    return "Basic " + b64encode(f":{pat}".encode()).decode()


@pytest.fixture
def parents():
    project = {"id": "22222222-2222-4222-8222-222222222222", "name": BASE["project"]}
    return {
        PROJECT: project,
        WIKI_API: {"id": ID, "projectId": project["id"]},
        REPO_API: {"id": ID, "project": project},
    }


@pytest.fixture
def devops(monkeypatch, parents):
    monkeypatch.setenv("FYRR_AZURE_DEVOPS_PAT", "pat")
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append((url.path, parse_qs(url.query)))
            if (
                self.headers.get("Authorization") != "Basic OnBhdA=="
                or self.headers.get("Accept") != "application/json"
            ):
                return self.send_json(400, {})
            if url.path in parents:
                return self.send_json(200, parents[url.path])
            if isinstance(response[0], list):
                item = response[0].pop(0)
                return (
                    self.send_json(item, {}) if isinstance(item, int) else self.send_json(200, item)
                )
            self.send_json(200, *response)

    with Serving(Handler) as server:
        response: list = []

        def run(scope, data, kind="content", headers=None):
            response[:] = [data, headers or {}]
            return testkit.run_sync(
                "azure-devops",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "personal_access_token": {"env": "FYRR_AZURE_DEVOPS_PAT"},
                },
                scope=BASE | scope,
                limits=SMALL_GROUP,
                readers=["grp:ops"],
            ).documents[-1]["body"]

        yield run, calls, server.endpoint, parents


@pytest.fixture
def entra(monkeypatch, parents, caplog, capsys):
    caplog.set_level("DEBUG")
    secret = "marker-app+&="
    client = "22222222-2222-4222-8222-222222222222"
    monkeypatch.setenv("SECRET", secret)
    monkeypatch.setenv("ALICE", "marker-alice")
    monkeypatch.setenv("BOB", "marker-bob")
    app = dict(tenant_id=ID, client_id=client, client_secret={"env": "SECRET"})
    profiles = [
        {"user_id": user, "personal_access_token": {"env": user.upper()}}
        for user in ("alice", "bob")
    ]
    source = dict(
        provider="azure-devops",
        source_id="ops",
        permissions="sync",
        settings=dict(app=app, profiles=profiles),
        scope=BASE | WORK,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    now = 0
    issued, calls, replies, logins = [], [], [], []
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
        auth = request.headers.get("Authorization")
        assert "Cookie" not in request.headers
        headers = {"Location": "https://other.example/leak", "Retry-After": "0"}
        if request.url == f"https://login.microsoftonline.com/{ID}/oauth2/v2.0/token":
            assert request.method == "POST" and auth is None
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert parse_qs(request.body) == {
                "grant_type": ["client_credentials"],
                "client_id": [client],
                "client_secret": [secret],
                "scope": ["499b84ac-1321-427f-aa17-267ca6975798/.default"],
            }
            headers["Set-Cookie"] = "id=login; Path=/"
            if logins:
                status, body = logins.pop(0)
            else:
                token = f"marker-issued-{len(issued)}"
                issued.append("Bearer " + token)
                status, body = 200, {"access_token": token, "expires_in": 100}
        else:
            assert request.method == "GET" and request.url.startswith("https://dev.azure.com/")
            assert request.headers["Accept"] == "application/json"
            path = urlsplit(request.url).path
            calls.append((path, auth))
            headers["Set-Cookie"] = "id=api; Path=/"
            if path in parents:
                status, body = 200, parents[path]
                if path == PROJECT:
                    now += 95
            else:
                status, body = replies.pop(0)
        # Keep the original URL for requests' cookie jar. Only the socket goes to loopback.
        reply = status, body, headers
        local = request.copy()
        local.url = server.endpoint
        return send(adapter, local, **(kwargs | {"proxies": {}}))

    monkeypatch.setattr(HTTPAdapter, "send", route)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now)
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    with Serving(Handler) as server:
        yield source, issued, calls, replies, logins
    output = str([record.getMessage() for record in caplog.get_records("call")]) + "".join(
        capsys.readouterr()
    )
    assert "marker-" not in output
    assert basic("marker-alice") not in output and basic("marker-bob") not in output


def test_app_renewal(entra):
    source, issued, calls, replies, _ = entra
    for scope, path, body in (
        (WIKI, f"{WIKI_API}/pages", {"path": "/Přehled", "content": "文"}),
        (GIT, f"{REPO_API}/items", FILE),
        (WORK, f"{API}/wit/workitems", ITEMS),
    ):
        source["scope"] = BASE | scope
        for status in (200, 401):
            calls.clear()
            issued.clear()
            replies[:] = [(401, {"error": "marker-refused"}), (status, body)]
            scan = runtime.open_connector(source)
            if status == 401:
                with pytest.raises(ValueError) as failure:
                    list(scan.content(None))
                assert host._failure(failure.value)["cause"] == "credential_refused"
            else:
                [batch] = scan.content(None)
                [row] = batch.changes.to_pylist()
                assert "marker-" not in str((row, batch.cursor))
            assert len(issued) == (3 if scope == WIKI else 2)
            if scope == WIKI:
                assert calls[:2] == [(PROJECT, issued[0]), (WIKI_API, issued[1])]
            if scope == GIT:
                assert calls[0] == (REPO_API, issued[0])
            assert calls[-2:] == [(path, issued[-2]), (path, issued[-1])]
            assert not replies


def test_app_profiles(entra, monkeypatch):
    source, issued, calls, replies, _ = entra
    work = f"{API}/wit/workitems"
    replies.append((200, ITEMS))
    [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    entries = iter([list(known.items())])
    calls.clear()
    replies[:] = [(200, ITEMS), (401, {}), (200, ITEMS)] * 2
    scan = runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(entries, []))
    )
    [grant] = next(scan.permissions(None)).documents
    assert grant.readers == ("usr:profile:ops:bob",)
    expected = [issued[-1], basic("marker-alice"), basic("marker-bob")]
    assert calls == [(work, auth) for auth in expected] * 2
    with monkeypatch.context() as patch:
        patch.setenv("ALICE", "marker-app+&=")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(runtime.open_connector(source).permissions(None))
        patch.setitem(source["settings"]["profiles"][0]["personal_access_token"], "env", "SECRET")
        with pytest.raises(ConfigError, match="dedicated token"):
            runtime.open_connector(source)


def test_app_failures(entra, subtests):
    source, _, calls, replies, logins = entra
    for login, api, count, cause in [
        (307, 200, 0, "other"),
        (400, 200, 0, "credential_refused"),
        (401, 200, 0, "credential_refused"),
        (403, 200, 0, "permission_missing"),
        (429, 200, 0, "rate_limited"),
        (500, 200, 0, "other"),
        (503, 200, 0, "other"),
        (200, 307, 1, "other"),
        (200, 403, 1, "permission_missing"),
        (200, 429, 6, "rate_limited"),
        (200, 500, 6, "other"),
        (200, 503, 6, "other"),
    ]:
        calls.clear()
        if login != 200:
            logins.append((login, {"error": "marker-login"}))
        replies[:] = [(api, {"error": "marker-api"})] * count
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            list(runtime.open_connector(source).content(None))
        assert not logins and not replies
        report = host._failure(failure.value)
        assert len(calls) == count and report["cause"] == cause
        assert (report["code"] == "azure_devops_token_refused") == (login in (400, 401))
        assert "marker-" not in str((failure.value, report))
    valid = {"access_token": "marker-issued", "expires_in": 100}
    logins.append((200, valid | {"token_type": "bEaReR"}))
    replies.append((200, ITEMS))
    [batch] = runtime.open_connector(source).content(None)
    assert batch.changes.num_rows == 1 and calls[-1][1] == "Bearer marker-issued"
    calls.clear()
    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(valid).encode(),
        [],
        {"access_token": "marker-issued"},
        {"expires_in": 100},
        valid | {"error": "marker-error"},
        valid | {"access_token": "bad token"},
        *(valid | {"token_type": kind} for kind in ("Basic", "", None, 1, ["Bearer"])),
        b'{"access_token":"","access_token":"synthetic","expires_in":100,"token_type":"Bearer"}',
        b'{"access_token":"synthetic","expires_in":100,"extra":{"a":1,"a":2}}',
        *(valid | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5)),
    ):
        with subtests.test():
            logins.append((200, body))
            replies[:] = [(200, ITEMS)]
            with pytest.raises(ValueError, match=r"^azure_devops_token_invalid$") as failure:
                list(runtime.open_connector(source).content(None))
            assert "marker-" not in str((failure.value, host._failure(failure.value)))
    assert not calls
    app = source["settings"]["app"]
    for settings in ({}, {"app": app, "personal_access_token": {"env": "ALICE"}}):
        with pytest.raises(ConfigError, match="exactly one"):
            Settings.parse(settings)
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({"app": app, "api_endpoint": "https://dev.azure.com.other.test"})


def test_project_documents(devops):
    run, calls, origin, _ = devops
    (wiki,) = run(WIKI, {"path": "/Přehled", "content": "文"})["changes"]
    (file,) = run(GIT, FILE)["changes"]
    (work,) = run(WORK, ITEMS)["changes"]
    base = "/fyrr/Ops%20team"
    common = {"api-version": ["7.1"], "includeContent": ["true"]}
    version = {"api-version": ["7.1"]}
    assert calls == [
        (PROJECT, version),
        (WIKI_API, version),
        (f"{WIKI_API}/pages", common | {"path": ["/Přehled"]}),
        (REPO_API, version),
        (
            f"{REPO_API}/items",
            common | {"path": ["/Guide.md"], "includeContentMetadata": ["true"]},
        ),
        (
            f"{API}/wit/workitems",
            {
                "ids": ["42"],
                "api-version": ["7.1"],
                "errorPolicy": ["omit"],
                "fields": ["System.TeamProject,System.Title,System.State,System.Description"],
            },
        ),
    ]
    assert wiki["root_id"] == f"azure-devops:wiki:{ID}:/Přehled"
    assert wiki["sections"][0]["text"] == "/Přehled\n\n文"
    assert file["root_id"] == f"azure-devops:file:{ID}:/Guide.md"
    assert file["sections"][0]["text"] == "/Guide.md\n\n# Read me 🦊"
    assert work["sections"][0]["text"] == "Výpadek\n\nDéjà & 東京"
    assert work["metadata"]["source_uri"] == origin + base + "/_workitems/edit/42"
    assert work["metadata"]["status"] == "Open"
    for row in (wiki, file, work):
        assert row["metadata"]["project"] == "Ops team"
        assert row["readers"] == ["grp:ops"]
    listing = run(WORK, ITEMS, "reconcile")
    assert listing["complete"] and listing["root_ids"] == ["azure-devops:fyrr:work-item:42"]


@pytest.mark.parametrize(
    ("scope", "data", "error"),
    [
        (GIT, FILE | {"contentMetadata": {"isBinary": True}}, "file"),
        (GIT, FILE | {"gitObjectType": "tree"}, "file"),
        (WIKI, FILE, "content"),
        (WORK, {"count": 0, "value": []}, "work_item"),
        (
            WORK,
            {"count": 1, "value": [{"id": 42, "fields": FIELDS | {"System.TeamProject": "other"}}]},
            "work_item",
        ),
        (WORK, {"count": 1, "value": [{"id": 41, "fields": FIELDS}]}, "work_item"),
    ],
)
def test_unexpected_content(devops, scope, data, error):
    run, _, _, _ = devops
    with pytest.raises(ValueError, match=f"^azure_devops_{error}_invalid$"):
        run(scope, data, "reconcile")


def test_unreadable_selection(devops, monkeypatch):
    run, _, _, _ = devops
    scope = WIKI | {"paths": ["/A", "/B", "/C"]}
    a, c = ({"path": path, "content": "文"} for path in ("/A", "/C"))
    for status in (401, 429):
        with pytest.raises(ValueError, match=r"^(http_failure|rate_header_invalid)$"):
            run(scope, [a, status, c])
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    with pytest.raises(ValueError, match=r"^transient_failure$"):
        run(scope, [a, *([503] * 6), c])
    for failure in (301, 403, 404, 410, a, {"path": "/B"}):
        rows = run(scope, [a, failure, c])["changes"]
        assert [r["sections"][0]["text"] for r in rows] == ["/A\n\n文", "\0", "/C\n\n文"]
        assert run(scope, [a, failure, c] * 2, "reconcile")["root_ids"] == [
            r["root_id"] for r in rows
        ]
    with pytest.raises(ValueError, match=r"^http_failure$"):
        run(scope, [403, 404, 410])
    items = [{"id": i, "fields": FIELDS if i != 2 else {}} for i in (1, 2, 3)]
    scope = {"work_item_ids": [1, 2, 3]}
    for values in (items[::2], [items[2], None, items[0]], items):
        data = {"count": len(values), "value": values}
        rows = run(scope, data)["changes"]
        assert [r["sections"][0]["text"] == "\0" for r in rows] == [False, True, False]
        assert run(scope, data, "reconcile")["root_ids"] == [r["root_id"] for r in rows]


@oversized
def test_all_quarantined(devops, body):
    run, _, _, _ = devops
    with pytest.raises(ValueError, match="azure_devops_content_invalid"):
        run(WIKI, {"path": "/Přehled", "content": body})
    with pytest.raises(ValueError, match="azure_devops_work_item_invalid"):
        run(WORK, {"count": 1, "value": [{"id": 42, "fields": FIELDS | {"System.Title": body}}]})


def test_complete_selection(devops):
    run, calls, _, parents = devops
    for scope, endpoint, change in (
        (WIKI, WIKI_API, {"projectId": ID}),
        (GIT, REPO_API, {"project": {"name": "other"}}),
        (GIT, REPO_API, {"id": "other"}),
    ):
        original = parents[endpoint]
        parents[endpoint] = original | change
        with pytest.raises(ValueError, match="azure_devops_project_mismatch"):
            run(scope, FILE, "reconcile")
        assert calls[-1][0] == endpoint
        parents[endpoint] = original
    row = {"id": 42, "fields": FIELDS}
    for data in (
        {"count": True, "value": [row]},
        {"count": 2, "value": [row]},
        {"count": 1, "value": [row | {"truncated": True}]},
    ):
        with pytest.raises(ValueError, match="azure_devops_work_item_invalid"):
            run(WORK, data, "reconcile")
    with pytest.raises(ValueError, match="azure_devops_work_item_invalid"):
        run({"work_item_ids": [42, 43]}, {"count": 2, "value": [row, row]}, "reconcile")
    for change in ({"partial": True}, {"errors": ["failed"]}, {"truncated": True}):
        with pytest.raises(ValueError, match="azure_devops_response_invalid"):
            run(GIT, FILE | change, "reconcile")
    with pytest.raises(ValueError, match="azure_devops_response_invalid"):
        run(GIT, FILE, headers={"X-MS-ContinuationToken": "more"})


def test_one_selection():
    for selection in (
        WORK | {"project": "Ops\n"},
        WORK | WIKI,
        WIKI | GIT,
        GIT | {"paths": ["/secret.bin"]},
        WIKI | {"paths": ["/../other"]},
        {"work_item_ids": [42, 42]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(BASE | selection)


@pytest.fixture
def delegated(monkeypatch):
    calls = []
    views = {}
    profiles = []
    for user in ("alice", "bob"):
        env = f"FYRR_TEST_AZURE_{user.upper()}"
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "personal_access_token": {"env": env}})
    monkeypatch.setenv("FYRR_TEST_AZURE", "pat")
    paths = ["/A.md", "/B.md"]

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            auth = self.headers["Authorization"]
            calls.append(auth)
            if url.path == f"{API}/wit/workitems":
                items = [{"id": i, "fields": FIELDS} for i in views[auth]]
                return self.send_json(200, {"count": len(items), "value": items})
            if url.path == REPO_API:
                return self.send_json(200, {"id": ID, "project": {"name": BASE["project"]}})
            path = parse_qs(url.query)["path"][0]
            text = views[auth][paths.index(path)]
            if text is None:
                return self.send_json(403, {})
            self.send_json(200, FILE | {"path": path, "content": text})

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "personal_access_token": {"env": "FYRR_TEST_AZURE"},
            "profiles": profiles,
        }
        source = {
            "source_id": "ops",
            "provider": "azure-devops",
            "permissions": "sync",
            "settings": settings,
            "scope": BASE | GIT | {"paths": paths},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known, scope=source["scope"]):
            chunks = iter([list(known.items())])
            return runtime.open_connector(
                source | {"scope": scope},
                revision_view=(lambda roots: known, lambda: next(chunks, [])),
            )

        yield scan, settings, views, calls


def test_personal_reads(delegated):
    scan, settings, views, calls = delegated
    primary, alice, bob = "Basic OnBhdA==", "Basic OmFsaWNl", "Basic OmJvYg=="
    full, edited, partial = ("A", "B"), ("new", "B"), ("A", None)
    roots = [f"azure-devops:file:{ID}:/{name}.md" for name in "AB"]
    published = {}
    for pair in (full, edited):
        views[primary] = pair
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        published[pair] = {r["root_id"]: r["source_revision"] for r in rows}
    assert set(calls) == {primary}

    # Model each file by its text. A denial on B proves nothing about B.
    views[bob] = ("short", "B")
    for current, personal, indexed in product(
        published, (full, edited, partial, ("A", "short")), published
    ):
        views[primary], views[alice] = current, personal
        known = published[indexed]
        grants = next(scan(known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == roots
        for i, grant in enumerate(grants):
            expected = tuple(
                f"usr:profile:ops:{user}"
                for user, pair in (("alice", personal), ("bob", views[bob]))
                if pair[i] == current[i] == indexed[i]
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    known = published[full]
    views[primary], views[alice] = full, partial
    assert [u.id for u in next(scan(known).members(None)).users] == [
        "profile:ops:alice",
        "profile:ops:bob",
    ]
    assert not next(scan({}).permissions(None)).documents
    views[primary] = partial
    grants = next(scan(known).permissions(None)).documents
    assert grants[0].readers == ("usr:profile:ops:alice",) and not grants[1].readers
    assert list(next(scan(known).listing(None)).root_ids) == roots
    for _ in range(2):
        [row] = next(scan(known).content(None)).changes.to_pylist()
        assert row["root_id"] == roots[1] and row["sections"][0]["text"] == "\0"
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    views[primary] = (None, None)
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    views[primary] = full
    assert not list(scan(known).content(None))
    scope = BASE | {"work_item_ids": [1, 2, 3]}
    views[primary], views[alice], views[bob] = [1, 2, 3], [1, 3], []
    rows = next(scan({}, scope).content(None)).changes.to_pylist()
    work = {r["root_id"]: r["source_revision"] for r in rows}
    grants = next(scan(work, scope).permissions(None)).documents
    reader = ("usr:profile:ops:alice",)
    assert [g.readers for g in grants] == [reader, (), reader]
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)


def test_profile_bindings(delegated, monkeypatch):
    scan, settings, _, calls = delegated
    alice, bob = settings["profiles"]
    for account in (settings, bob):
        with monkeypatch.context() as patch:
            patch.setitem(alice, "personal_access_token", account["personal_access_token"])
            with pytest.raises(ConfigError, match="dedicated token"):
                scan({})
    with monkeypatch.context() as patch:
        patch.setitem(alice, "user_id", "bob")
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan({})
    for token in ("pat", "bob "):
        monkeypatch.setenv("FYRR_TEST_AZURE_ALICE", token)
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan({}).permissions(None))
    assert not calls


if __name__ == "__main__":
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/fake/request_log":
                result = {"total": len(calls), "personal": calls.count(basic("alice"))}
                calls.clear()
                return self.send_json(200, {"result": result})
            self.send_json(404, {})

        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            if urlsplit(self.path).path != f"{API}/wit/workitems":
                return self.send_json(404, {})
            if auth in (basic("synthetic"), basic("alice")):
                return self.send_json(200, ITEMS)
            status = {basic("denied-marker"): 403, basic("limited-marker"): 429}
            self.send_json(status.get(auth, 401), {"error": "response-marker"})

    with Serving(Handler) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
