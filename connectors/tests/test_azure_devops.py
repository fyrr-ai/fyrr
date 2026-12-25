"""Azure DevOps REST through installed provider discovery, HTTP and Arrow."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import runtime, testkit
from fyrr_connectors.azure_devops.config import Scope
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


@pytest.fixture
def devops(monkeypatch):
    monkeypatch.setenv("FYRR_AZURE_DEVOPS_PAT", "pat")
    calls = []
    project = {"id": "22222222-2222-4222-8222-222222222222", "name": BASE["project"]}
    parents = {
        PROJECT: project,
        WIKI_API: {"id": ID, "projectId": project["id"]},
        REPO_API: {"id": ID, "project": project},
    }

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


def test_project_documents(devops):
    run, calls, origin, _ = devops
    (wiki,) = run(WIKI, {"path": "/Přehled", "content": "文"})["changes"]
    (file,) = run(GIT, FILE)["changes"]
    items = {"count": 1, "value": [{"id": 42, "fields": FIELDS}]}
    (work,) = run(WORK, items)["changes"]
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
    listing = run(WORK, items, "reconcile")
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
