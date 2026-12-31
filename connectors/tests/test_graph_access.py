"""Microsoft Graph app renewal for fixed readers and delegated access for sync."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving, WorldAdapter

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors._graph_access import Settings
from fyrr_connectors.config import ConfigError

ALICE = "44444444-4444-4444-8444-444444444444"
BOB = "55555555-5555-4555-8555-555555555555"
LIBRARY = {"drive_id": "b!docs", "folder_id": "folder"}
FILE = {
    "id": "01ABC",
    "name": "Notes.md",
    "size": 4,
    "file": {},
    "eTag": "v1",
    "parentReference": {"driveId": "b!docs", "id": "folder"},
    "webUrl": "https://contoso.sharepoint.com/docs/Notes.md",
    "lastModifiedDateTime": "2026-03-01T10:00:00Z",
}
DRIVE = "/v1.0/drives/b!docs/items"
ROOT = "onedrive:b!docs:01ABC"


def test_delegated_profiles(monkeypatch):
    for env in ("PRIMARY", "ALICE", "BOB"):
        monkeypatch.setenv("FYRR_TEST_" + env, env.lower())
    profiles = [
        {"user_id": ALICE, "access_token": {"env": "FYRR_TEST_ALICE"}},
        {"user_id": BOB, "access_token": {"env": "FYRR_TEST_BOB"}},
    ]
    ids = {"alice": ALICE, "bob": BOB}
    views = {"primary": "v1", "alice": "v1", "bob": "redacted"}
    me = {"id": ALICE, "accountEnabled": True}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            token = self.headers.get("Authorization")
            if token not in ("Bearer primary", "Bearer alice", "Bearer bob"):
                return self.send_json(401, {})
            who = token.split()[1]
            calls.append(who)
            url = urlsplit(self.path)
            if url.path == "/v1.0/me" and parse_qs(url.query) == {"$select": ["id,accountEnabled"]}:
                if who == "alice":
                    return self.send_json(200, me)
                if who == "bob":
                    return self.send_json(200, {"id": BOB, "accountEnabled": True})
            view = views[who]
            file = dict(FILE, eTag="v2" if view == "v2" else "v1")
            if url.path == DRIVE + "/folder/children":
                page = {"value": [file]}
                if view == "partial":
                    if url.query == "$skiptoken=next":
                        return self.send_json(200, {"value": [], "error": {}})
                    page["@odata.nextLink"] = server.endpoint + url.path + "?$skiptoken=next"
                return self.send_json(200, page)
            if url.path == DRIVE + "/01ABC/content":
                if view == "denied":
                    return self.send_json(403, {})
                return self.send_json(200, b"diff" if view == "redacted" else b"same")
            if url.path == DRIVE + "/01ABC":
                return self.send_json(200, file)
            self.send_json(400, {})

    with Serving(Handler) as server:
        prefix = "usr:graph:" + urlsplit(server.endpoint).netloc + ":"
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_PRIMARY"},
            "profiles": profiles,
        }
        source = dict(
            provider="onedrive",
            source_id="docs",
            permissions="sync",
            settings=settings,
            scope=LIBRARY,
            limits=asdict(testkit.DEFAULT_LIMITS),
        )

        def grants():
            return [
                r
                for batch in runtime.open_connector(source).permissions(None)
                for r in batch.documents
            ]

        [grant] = grants()
        assert grant.readers == (prefix + ALICE,)
        [members] = runtime.open_connector(source).members(None)
        assert [user.id for user in members.users] == [prefix[4:] + ALICE]
        for invalid in (
            {"id": ALICE},
            {"accountEnabled": True},
            {"id": BOB, "accountEnabled": True},
            {"id": ALICE, "accountEnabled": False},
            {"id": ALICE, "accountEnabled": 1},
            {"id": ALICE, "accountEnabled": True, "error": {}},
        ):
            me = invalid
            assert not grants()
        me = {"id": ALICE, "accountEnabled": True}
        calls.clear()
        for shared in ("primary ", "bob"):
            with monkeypatch.context() as patch:
                patch.setenv("FYRR_TEST_ALICE", shared)
                with pytest.raises(ConfigError, match="dedicated token"):
                    grants()
        assert not calls
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["access_token"], "env", "FYRR_TEST_PRIMARY")
            with pytest.raises(ConfigError, match="dedicated token"):
                Settings.parse(settings)

        revisions = {}
        for tag in ("v1", "v2"):
            views["primary"] = tag
            [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            revisions[tag] = row["source_revision"]
        assert revisions["v1"] != revisions["v2"]

        # Only a complete view matching both the service account and the index grants access.
        states = ("v1", "v2", "redacted", "denied", "partial")
        for indexed, primary, alice, bob in product(revisions, revisions, states, states):
            views.update(primary=primary, alice=alice, bob=bob)
            revision = revisions[indexed]
            pages = iter([[(ROOT, revision)]])
            api = runtime.open_connector(
                source, revision_view=(None, lambda pages=pages: next(pages, []))
            )
            [grant] = next(api.permissions(None)).documents
            expected = tuple(
                prefix + uid for who, uid in ids.items() if views[who] == primary == indexed
            )
            assert grant.root_id == ROOT and grant.readers == expected
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                expected
            )
        profiles.append(profiles[0])
        with pytest.raises(ConfigError, match="duplicate user ID"):
            Settings.parse(settings)
        profiles.clear()
        assert not grants()


APP = {"tenant_id": ALICE, "client_id": BOB, "client_secret": {"env": "FYRR_TEST_APP"}}


def test_app_is_only_for_fixed_readers():
    source = dict(
        source_id="docs",
        permissions="fixed",
        settings={"app": APP},
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    for provider, scope in [
        ("onedrive", LIBRARY),
        ("sharepoint", {"site_id": f"contoso.sharepoint.com,{ALICE},{BOB}"}),
        ("teams", {"team_id": ALICE, "channel_id": "19:abc@thread.tacv2"}),
        ("outlook", {"mailbox_id": ALICE, "folder_id": "mail"}),
        (
            "outlook-calendar",
            dict(owner_id=ALICE, calendar_id="cal", start_date="2026-03-01", end_date="2026-03-02"),
        ),
    ]:
        fixed = dict(source, provider=provider, scope=scope)
        runtime.open_connector(fixed)
        with pytest.raises(ConfigError, match="fixed"):
            runtime.open_connector(dict(fixed, permissions="sync"))
    with pytest.raises(ConfigError, match="app"):
        runtime.open_connector(
            dict(source, provider="onenote", scope=dict(owner_id=ALICE, section_id="abc"))
        )
    for invalid in (
        {},
        dict(app=APP, access_token={"env": "TOKEN"}),
        dict(app=APP, profiles=[dict(user_id=ALICE, access_token={"env": "TOKEN"})]),
        dict(app=APP, api_endpoint="https://elsewhere.example"),
        dict(app=dict(APP, tenant_id="../common")),
        dict(app=dict(APP, client_secret="inline")),
    ):
        with pytest.raises(ConfigError):
            Settings.parse(invalid)


def test_graph_app_renewal(monkeypatch, caplog, capsys):
    caplog.set_level("DEBUG")
    secret = "marker-client+secret&="
    token = "marker-access-token"
    monkeypatch.setenv("FYRR_TEST_APP", secret)
    source = dict(
        provider="onedrive",
        source_id="docs",
        permissions="fixed",
        readers=["grp:eng"],
        settings={"app": APP},
        scope=LIBRARY,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    now = 0
    issued = 0
    calls = []
    error = {"error": secret + token}
    status = 200
    lifetime = 120
    listing = DRIVE + "/folder/children"
    download = DRIVE + "/01ABC/content"
    next_page = listing + "?$skiptoken=next"
    origin = "https://graph.microsoft.com"

    def answer(request):
        nonlocal issued, now
        auth = request.headers.get("Authorization")
        if request.method == "POST":
            assert request.url == f"https://login.microsoftonline.com/{ALICE}/oauth2/v2.0/token"
            assert auth is None
            assert parse_qs(request.body) == {
                "grant_type": ["client_credentials"],
                "client_id": [BOB],
                "client_secret": [secret],
                "scope": [origin + "/.default"],
            }
            if status == 400:
                return 400, error, {}
            issued += 1
            return 200, {"access_token": token + str(issued), "expires_in": lifetime}, {}
        assert request.url.startswith(origin + "/")
        path = urlsplit(request.url).path
        calls.append((path, auth))
        if status != 200:
            return status, error, {}
        if request.url == origin + next_page:
            # A normal folder listing does not request a collection count.
            return 200, {"value": [], "@odata.count": 2}, {}
        if path == listing:
            now += 115
            return 200, {"value": [FILE], "@odata.nextLink": origin + next_page}, {}
        if path == download:
            if issued == 2:
                return 401, error, {}
            return 200, b"same", {}
        assert path == DRIVE + "/01ABC"
        now += 121
        return 200, FILE, {}

    original = _http.session

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now, raising=False)
    [(header, rows)] = runtime.run(source, "content", None)
    assert rows.to_pylist()[0]["root_id"] == ROOT
    assert [path for path, _ in calls] == [listing, download, download, DRIVE + "/01ABC", listing]
    assert [auth for _, auth in calls] == [f"Bearer {token}{n}" for n in (1, 2, 3, 3, 4)]
    outputs = [header, repr(rows.to_pylist())]
    # Even with no retry wait left, sync can renew a rejected token. Each
    # login and Graph request must fit exactly once in the HTTP budget.
    calls.clear()
    issued = 0
    budget = _http.CheckBudget(_http.time.monotonic() + 60, 9, retry_seconds=0)
    previous = _http.check_budget.set(budget)
    try:
        list(runtime.run(source, "content", None))
        assert issued == 4 and len(calls) == 5 and budget.remaining == 0
    finally:
        _http.check_budget.reset(previous)
    for refusal, count, cause in [
        (400, 0, "credential_refused"),
        (403, 1, "permission_missing"),
        (401, 2, "credential_refused"),
    ]:
        status = refusal
        calls.clear()
        with pytest.raises(runtime.ProviderFailure) as failure:
            next(runtime.run(source, "reconcile", None))
        assert len(calls) == count
        report = host._failure(failure.value)
        assert report["cause"] == cause
        outputs.extend([str(failure.value), str(failure.value.__context__), str(report)])
    # A pasted token still fails on the first 401 without contacting Entra.
    status = 401
    calls.clear()
    monkeypatch.setenv("FYRR_TEST_PASTED", token)
    pasted = dict(source, settings={"access_token": {"env": "FYRR_TEST_PASTED"}})
    with pytest.raises(ValueError, match="http_failure"):
        next(runtime.open_connector(pasted).content(None))
    assert calls == [(listing, f"Bearer {token}")]
    status = 200
    for invalid in (0, -1, True, None, "3600", 10**400):
        lifetime = invalid
        with pytest.raises(ValueError, match="graph_token_invalid"):
            next(runtime.open_connector(source).content(None))
    outputs.extend([caplog.text, *capsys.readouterr()])
    for value in (secret, token):
        assert all(value not in output for output in outputs)


def test_sharepoint_check_counts_app_login(monkeypatch):
    from fake_http import check_source

    monkeypatch.setenv("FYRR_TEST_APP", "synthetic")
    calls = []
    status = 200

    def answer(request):
        calls.append(request.method)
        if request.method == "POST":
            return 200, {"access_token": "synthetic", "expires_in": 3600}, {}
        assert request.headers["Authorization"] == "Bearer synthetic"
        return (
            status,
            {
                "value": [],
                "@odata.nextLink": f"https://graph.microsoft.com/v1.0/sites/getAllSites?page={len(calls)}",
            },
            {},
        )

    original = _http.session

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    assert check_source("sharepoint", {"app": APP}, {"sites": ["*"]}) == {
        "t": "limited",
        "count": 0,
    }
    assert calls == ["POST"] + ["GET"] * 7
    calls.clear()
    status = 401
    assert (
        check_source("sharepoint", {"app": APP}, {"sites": ["*"]})["cause"] == "credential_refused"
    )
    assert calls == ["POST", "GET"]
