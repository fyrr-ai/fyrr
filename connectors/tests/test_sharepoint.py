"""SharePoint pages and library files through the installed provider and loopback Graph."""

import json
import sys
from contextlib import contextmanager
from dataclasses import asdict
from itertools import product
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import word
from fake_http import JsonHandler, Serving, check_source
from file_scans import scan
from jsonschema import Draft202012Validator
from test_onedrive import DRIVE_ROOT, graph_object

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.sharepoint.config import Scope
from fyrr_connectors.sharepoint.connector import _canvas_text

SITE = (
    "contoso.sharepoint.com,11111111-1111-4111-8111-111111111111,"
    "22222222-2222-4222-8222-222222222222"
)
ID = "33333333-3333-4333-8333-333333333333"
SITE_PATH = f"/v1.0/sites/{SITE}"
URL = "https://contoso.sharepoint.com/sites/docs"
BASE = SITE_PATH + "/pages"
LIST = BASE + "/microsoft.graph.sitePage"
DETAIL = f"{BASE}/{ID}/microsoft.graph.sitePage"
PAGE: dict = {
    "@odata.type": "#microsoft.graph.sitePage",
    "id": ID,
    "publishingState": {
        "@odata.type": "#microsoft.graph.publicationFacet",
        "level": "published",
        "versionId": "2.0",
    },
}
DRAFT = dict(PAGE, publishingState=graph_object("publicationFacet", level="draft"))
TEXT = {
    "@odata.type": "#microsoft.graph.textWebPart",
    "innerHtml": "<p>na<b>sta</b>vení &amp; 東京</p>",
}
OTHER = {"@odata.type": "#microsoft.graph.standardWebPart", "innerHtml": "private"}
SIDE = graph_object("textWebPart", innerHtml="<p>Více</p>")

DRIVES = SITE_PATH + "/drives"
LIBRARY = {"drive_id": "b!docs", "folder_id": "folder"}
DRIVE = {"@odata.type": "#microsoft.graph.drive", "id": "b!docs", "driveType": "documentLibrary"}
USERS = {
    "alice": "44444444-4444-4444-8444-444444444444",
    "bob": "55555555-5555-4555-8555-555555555555",
}
ITEM = "/v1.0/drives/b!docs/items/01ABC"
CHILDREN = "/v1.0/drives/b!docs/items/folder/children"


@pytest.fixture
def graph(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_SHAREPOINT", "synthetic")
    profiles = []
    for token, uid in USERS.items():
        env = "FYRR_TEST_" + token.upper()
        monkeypatch.setenv(env, token)
        profiles.append({"user_id": uid, "access_token": {"env": env}})
    with graph_server(profiles) as server:
        yield server


@contextmanager
def graph_server(profiles):
    calls = []
    responses: dict = {
        SITE_PATH: {"@odata.type": "#microsoft.graph.site", "id": SITE, "webUrl": URL}
    }
    views = {token: {} for token in USERS}
    responses[DETAIL] = {
        **PAGE,
        "title": "Příručka",
        "webUrl": URL + "/SitePages/Home.aspx",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
        "parentReference": {"@odata.type": "#microsoft.graph.itemReference", "siteId": SITE},
        "canvasLayout": {
            "@odata.type": "#microsoft.graph.canvasLayout",
            "horizontalSections": [
                {
                    "@odata.type": "#microsoft.graph.horizontalSection",
                    "columns": [
                        {
                            "@odata.type": "#microsoft.graph.horizontalSectionColumn",
                            "webparts": [TEXT, OTHER],
                        }
                    ],
                }
            ],
            "verticalSection": {
                "@odata.type": "#microsoft.graph.verticalSection",
                "webparts": [SIDE],
            },
        },
    }

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/fake/add_public_groups":
                for digit in "456789":
                    group = ID[:-1] + digit
                    responses[GROUPS]["value"].append({"id": group, "visibility": "Public"})
                    responses[f"{GROUPS}/{group}/sites/root"] = {"id": SITE[:-1] + digit}
                return self.send_json(200, {"result": True})
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": calls})
            calls.clear()

        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            calls.append((url.path, query))
            token = self.headers.get("Authorization", "").removeprefix("Bearer ")
            if token not in views and token != "synthetic":
                return self.send_json(
                    401, {"error": {"code": "InvalidAuthenticationToken", "message": ""}}
                )
            if url.path in views.get(token, {}):
                value = views[token][url.path]
                if isinstance(value, list):
                    value = value.pop(0)
                if url.query == "after":
                    return self.send_json(403, {"error": {"code": "accessDenied", "message": ""}})
                if isinstance(value, int):
                    return self.send_json(
                        value, {"error": {"code": "requestFailed", "message": ""}}
                    )
                return self.send_json(200, value)
            if url.path == LIST and "$skiptoken" in query:
                return self.send_json(200, {"value": [PAGE]})
            if url.path in responses:
                value = responses[url.path]
                return self.send_json(200, value.pop(0) if isinstance(value, list) else value)
            self.send_json(404, {"error": {"code": "itemNotFound", "message": ""}})

    with Serving(Handler) as server:
        responses[LIST] = {
            "value": [],
            "@odata.nextLink": server.endpoint + LIST + "?$skiptoken=a%2Bb",
        }

        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_SHAREPOINT"},
        }

        def run(kind, library=None):
            scope = {"site_id": SITE}
            if library is not None:
                scope["library"] = library
            return testkit.run_sync(
                "sharepoint",
                kind,
                permissions="fixed",
                settings=settings,
                scope=scope,
            )

        source = dict(
            provider="sharepoint",
            source_id="docs",
            permissions="sync",
            settings=dict(settings, profiles=profiles),
            scope={"site_id": SITE, "library": LIBRARY},
            limits=asdict(testkit.DEFAULT_LIMITS),
        )
        yield SimpleNamespace(run=run, responses=responses, calls=calls, views=views, source=source)


def unpublished_pages():
    return [
        dict(
            PAGE,
            id=str(i) + ID[1:],
            publishingState=dict(PAGE["publishingState"], level=level, versionId=version),
        )
        for i, (level, version) in enumerate(
            [("draft", "1.0"), ("checkout", "2.0"), ("published", "1.2")]
        )
    ]


def test_published_pages(graph):
    detail = graph.responses[DETAIL]
    graph.responses[LIST]["value"] = unpublished_pages()
    [page] = graph.run("content").documents[0]["body"]["changes"]
    assert graph.calls == [
        (SITE_PATH, {"$select": ["id,webUrl"]}),
        (LIST, {"$select": ["id,publishingState"]}),
        (LIST, {"$skiptoken": ["a+b"]}),
        (DETAIL, {"$expand": ["canvasLayout"]}),
    ]
    assert page["root_id"] == f"sharepoint:{SITE}:page:{ID}"
    assert page["readers"] == ["grp:testkit"]
    assert page["sections"][0]["text"] == "Příručka\n\nnastavení & 東京\n\nVíce"
    assert page["metadata"] == {
        "source_type": "sharepoint-page",
        "source_uri": detail["webUrl"],
        "title": detail["title"],
        "project": SITE,
        "status": "published",
        "updated_at": detail["lastModifiedDateTime"],
        "labels": [],
    }
    listing = graph.run("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [page["root_id"]]

    # Keep the legacy spellings separate from the Graph v1.0 responses.
    legacy = {**SIDE, "@odata.type": "#oneDrive.textWebPart"}
    canvas = {"horizontalSections": [], "verticalSection": {"webParts": [legacy]}}
    assert _canvas_text(canvas) == "Více"


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"webUrl": URL + "-other/SitePages/Home.aspx"}, "page_invalid"),
        ({"webUrl": URL + "/%2e%2e/private/Home.aspx"}, "page_invalid"),
        ({"error": {}}, "state_invalid"),
        ({"publishingState": None}, "state_invalid"),
        ({"publishingState": {"level": "published"}}, "state_invalid"),
        ({"publishingState": {"level": "draft", "versionId": "2.0"}}, "page_changed"),
        ({"publishingState": {**PAGE["publishingState"], "checkedOutBy": {}}}, "page_changed"),
        ({"publishingState": {"level": "published", "versionId": "3.0"}}, "page_changed"),
        ({"id": "4" + ID[1:]}, "page_changed"),
        ({"webUrl": "https://other.sharepoint.com/sites/docs/SitePages/Home.aspx"}, "page_invalid"),
        ({"parentReference": {"siteId": "other"}}, "page_invalid"),
        ({"canvasLayout": {"horizontalSections": [{}]}}, "canvas_invalid"),
        (
            {
                "canvasLayout": {
                    "horizontalSections": [],
                    "horizontalSections@odata.nextLink": "more",
                }
            },
            "canvas_invalid",
        ),
    ],
)
def test_reject_incomplete_scan(graph, change, error):
    graph.responses[DETAIL].update(change)
    with pytest.raises(ValueError, match=f"^sharepoint_{error}$"):
        graph.run("reconcile")


def test_explicit_site(graph):
    site = graph.responses[SITE_PATH]
    site["id"] = SITE.replace("2222", "3333")
    with pytest.raises(ValueError, match="sharepoint_site_invalid"):
        graph.run("reconcile")
    assert [path for path, _ in graph.calls] == [SITE_PATH]
    site["id"] = SITE
    graph.responses[LIST]["value"] = [DRAFT]
    with pytest.raises(ValueError, match="sharepoint_id_invalid"):
        graph.run("reconcile")
    for site in ("root", ID, "https://" + SITE, SITE + "/pages", SITE + "?query"):
        with pytest.raises(ConfigError, match=r"scope\.site_id"):
            Scope.parse({"site_id": site})


def library_files():
    content = "Tým 🦊".encode()
    file = {
        "@odata.type": "#microsoft.graph.driveItem",
        "id": "01ABC",
        "name": "Notes.md",
        "file": {"@odata.type": "#microsoft.graph.file"},
        "parentReference": {
            "@odata.type": "#microsoft.graph.itemReference",
            "driveId": "b!docs",
            "id": "folder",
        },
        "size": len(content),
        "eTag": '"v1"',
        "webUrl": URL + "/Notes.md",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
    }
    return {
        DRIVES: {"value": [{"@odata.type": "#microsoft.graph.drive", "id": "other"}, DRIVE]},
        CHILDREN: {"value": [file]},
        ITEM: file,
        ITEM + "/content": content,
    }


def test_site_library_and_pages(graph, monkeypatch):
    responses = graph.responses
    responses.update(library_files())
    file = responses[ITEM]
    [page, item] = graph.run("content", LIBRARY).documents[0]["body"]["changes"]
    assert [path for path, _ in graph.calls] == [
        SITE_PATH,
        LIST,
        LIST,
        DETAIL,
        DRIVES,
        CHILDREN,
        ITEM + "/content",
        ITEM,
    ]
    assert (
        page["source_revision"]
        == "503fa7fa978bacafb9d70c2239a013bd39d4d600e1257736d1530fbdbc5ff848"
    )
    assert item["source_revision"] == (
        "5b14bc3e81590c8a71302581e504ece45633ca10ab781e6551c41caae893dd80:"
        "396d17cc00293694ec8df18f715d9028bf7b812858d53ab1d899fd1902baaa56"
    )
    assert graph.calls[4] == (DRIVES, {"$select": ["id,driveType"]})
    assert item["root_id"] == f"sharepoint:{SITE}:file:b!docs:01ABC"
    assert item["readers"] == ["grp:testkit"]
    assert item["metadata"]["source_type"] == "sharepoint-file"
    assert item["metadata"]["project"] == SITE
    assert item["sections"] == [{"text": "Notes.md\n\nTým 🦊"}]
    listing = graph.run("reconcile", LIBRARY).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [item["root_id"], page["root_id"]]
    content = word("Čtení 東京")
    responses[ITEM + "/content"] = content
    file.update(name="Guide.DOCX", size=len(content))
    assert graph.run("content", LIBRARY).documents[0]["body"]["changes"] == [page]
    scope = dict(LIBRARY, include_documents=True)
    [_, doc] = graph.run("content", scope).documents[0]["body"]["changes"]
    assert doc["sections"] == [{"text": "Guide.DOCX\n\nČtení 東京"}]
    file.update(name="Notes.md", webUrl=URL + "-other/Notes.md")
    graph.calls.clear()
    [same, blocked] = graph.run("content", LIBRARY).documents[0]["body"]["changes"]
    assert same == page and blocked["root_id"] == item["root_id"]
    assert blocked["sections"] == [{"text": "\0"}]
    assert graph.calls[-1][0] == CHILDREN

    monkeypatch.setattr("fyrr_connectors._http.MAX_ENTRIES", 2)
    responses[CHILDREN]["value"] = [dict(file, id=f"item{i}") for i in range(3)]
    with pytest.raises(ValueError, match="document_limit"):
        graph.run("reconcile", LIBRARY)


@pytest.mark.parametrize("provider", ["onedrive", "sharepoint"])
def test_tree_moves_and_profiles(graph, provider):
    files, views = graph.responses, graph.views
    files.update(library_files())
    settings = graph.source["settings"]
    library = {"drive_id": "b!docs", "include_subfolders": True}
    scope = library if provider == "onedrive" else {"site_id": SITE, "library": library}
    if provider == "sharepoint":
        schema = Draft202012Validator(Scope.json_schema())
        assert schema.is_valid(scope) and schema.is_valid({"site_id": SITE})
        assert not schema.is_valid({"site_id": SITE, "library": {"drive_id": "b!docs"}})
    base = ITEM.rsplit("/", 1)[0]
    root = base.removesuffix("/items") + "/root"
    sub = base + "/sub/children"
    deep = base + "/deep/children"
    files[root] = DRIVE_ROOT
    parent = files[ITEM]["parentReference"]
    child = graph_object(
        "driveItem", id="sub", folder=graph_object("folder"), parentReference=parent
    )
    files[CHILDREN]["value"].append(child)
    nested = dict(files[ITEM], id="nested", parentReference=dict(parent, id="sub"))
    files[sub] = {
        "value": [nested, dict(child, id="deep", parentReference=nested["parentReference"])]
    }
    shared = dict(files[ITEM], id="shared", parentReference=dict(parent, id="deep"))
    files[deep] = {"value": [shared]}
    for item in (nested, shared):
        path = base + "/" + item["id"]
        files[path] = item
        files[path + "/content"] = files[ITEM + "/content"]
    known = {}

    def source():
        return scan(provider, settings, scope, known, readers=())

    def sync():
        result = []
        for batch in source().content(None):
            for row in batch.changes.to_pylist():
                known[row["root_id"]] = row["source_revision"]
                result.append((row["op"], row["root_id"].split(":")[-1]))
        return result

    suffixes = ([ID] if provider == "sharepoint" else []) + ["01ABC", "nested", "shared"]
    assert sync() == [("upsert", key) for key in suffixes]
    graph.calls.clear()
    assert sync() == []
    assert [path for path, _ in graph.calls if path.startswith("/v1.0/drives/")] == [
        root,
        CHILDREN,
        sub,
        deep,
    ]
    for token, uid in USERS.items():
        views[token]["/v1.0/me"] = graph_object("user", id=uid, accountEnabled=True)

    def grants():
        return {
            doc.root_id.split(":")[-1]: {reader.split(":")[-1] for reader in doc.readers}
            for doc in next(source().permissions(None)).documents
        }

    # Direct invitations to a grandchild survive a denied parent. Even a late
    # refusal discards the first page, and duplicate shares do not grant twice.
    views["bob"][CHILDREN] = 404
    views["bob"][base + "/shared/content"] = 403
    views["alice"][CHILDREN] = {"value": [files[ITEM], dict(nested, parentReference=parent)]}
    for denied in (
        403,
        404,
        {**files[sub], "@odata.nextLink": settings["api_endpoint"] + sub + "?after"},
    ):
        views["alice"][sub] = denied
        expected = {"01ABC": {USERS["alice"]}, "nested": {USERS["bob"]}, "shared": {USERS["alice"]}}
        if provider == "sharepoint":
            expected[ID] = set(USERS.values())
        assert grants() == expected

    # Check the same file with another profile and the primary account.
    path = base + "/shared/content"
    views["synthetic"] = {path: 401}
    with pytest.raises(ValueError, match="http_failure"):
        grants()
    views["synthetic"][path] = [451, files[path]]
    assert grants() == {**expected, "shared": set()}
    views["synthetic"].clear()
    assert grants() == expected

    views["alice"][CHILDREN] = 403
    for response in ({path: 410}, {base + "/shared": dict(shared, eTag="changed")}):
        views["synthetic"] = response
        current = grants()
        assert current == {**expected, "01ABC": set(), "shared": set()}
        members = next(source().members(None)).users
        assert {u.id.split(":")[-1] for u in members} == set().union(*current.values())
    views["synthetic"].clear()

    library["folder_id"] = "folder"
    child["name"] = "Čtení 東京"
    files[sub]["value"].remove(nested)
    nested.update(name="Moved.md", parentReference=shared["parentReference"])
    files[deep]["value"].append(nested)
    assert sync() == [("upsert", "nested")]
    assert len(known) == len(suffixes)
    # A duplicate can match childCount while hiding the other indexed file.
    [branch] = files[sub]["value"]
    branch["folder"] = graph_object("folder", childCount=2)
    files[deep] = {"value": [shared, shared]}
    with pytest.raises(ValueError, match="onedrive_item_invalid"):
        next(source().content(None))
    link = settings["api_endpoint"] + deep + "?page=2"
    files[deep] = [{"value": [shared], "@odata.nextLink": link}, {"value": [shared]}] * 2
    with pytest.raises(ValueError, match="onedrive_item_invalid"):
        next(source().listing(None))
    branch["folder"] = graph_object("folder")
    del files[deep]
    for code in ("http_failure", "graph_response_invalid"):
        with pytest.raises(ValueError, match=code):
            next(source().content(None))
        with pytest.raises(ValueError, match=code):
            next(source().listing(None))
        files[deep] = {"value": [], "partial": True}
    # The first walk missed the file. An incomplete confirmation cannot delete it.
    files[deep] = [{"value": [shared]}, {"value": [], "partial": True}]
    with pytest.raises(ValueError, match="graph_response_invalid"):
        next(source().content(None))
    files[deep] = {"value": [shared]}
    assert sync() == [("delete", "nested")]


@pytest.mark.parametrize("provider", ["onedrive", "sharepoint"])
@pytest.mark.parametrize("event", ["missing", "denied", "add", "move"])
def test_tree_changes_during_scan(graph, provider, event):
    files = graph.responses
    files.update(library_files())
    files[LIST] = {"value": []}
    library = dict(LIBRARY, include_subfolders=True)
    scope = library if provider == "onedrive" else {"site_id": SITE, "library": library}
    base = ITEM.rsplit("/", 1)[0]
    parent = files[ITEM]["parentReference"]
    child = graph_object(
        "driveItem", id="sub", folder=graph_object("folder", childCount=1), parentReference=parent
    )
    files[CHILDREN]["value"].append(child)
    nested = dict(files[ITEM], id="nested", parentReference=dict(parent, id="sub"))
    files[base + "/nested"] = nested
    files[base + "/nested/content"] = files[ITEM + "/content"]
    files[base + "/sub/children"] = {"value": [nested]}
    known = {}

    def source():
        return scan(provider, graph.source["settings"], scope, known, readers=())

    [batch] = source().content(None)
    known.update((row["root_id"], row["source_revision"]) for row in batch.changes.to_pylist())
    assert len(known) == 2 and not any(path == base + "/sub" for path, _ in graph.calls)
    if event in ("missing", "denied"):
        del child["folder"]
        if event == "denied":
            child["error"] = {"code": "accessDenied"}
        for walk in (source().content, source().listing, source().permissions):
            with pytest.raises(ValueError, match="onedrive_item_invalid"):
                next(walk(None))
        return

    graph.calls.clear()
    if event == "add":
        added = dict(nested, id="added")
        files[base + "/sub/children"]["value"].append(added)
        files[base + "/added"] = added
        files[base + "/added/content"] = files[ITEM + "/content"]
        files[base + "/sub"] = dict(child, folder=graph_object("folder", childCount=2))
        [row] = [r for batch in source().content(None) for r in batch.changes.to_pylist()]
        assert row["root_id"].endswith(":added")
    else:
        # The file appeared under two parents during the primary walk.
        child["folder"]["childCount"] = 2
        moved = dict(files[ITEM], parentReference=nested["parentReference"])
        files[base + "/sub/children"]["value"].append(moved)
        files[ITEM] = moved
        assert not list(source().content(None))
    for token, uid in USERS.items():
        graph.views[token]["/v1.0/me"] = graph_object("user", id=uid, accountEnabled=True)
        graph.views[token][CHILDREN] = {"value": [child]}
    [grants] = source().permissions(None)
    readers = {doc.root_id.split(":")[-1]: doc.readers for doc in grants.documents}
    assert len(readers["nested"]) == 2
    checks = [q for path, q in graph.calls if path == base + "/sub"]
    if event == "add":
        assert not readers["01ABC"] and checks == [{"$select": ["id,folder"]}] * 3
    else:
        assert not checks and sum(path == ITEM + "/content" for path, _ in graph.calls) == 4


def test_refuse_unverified_library_before_download(graph):
    for drives in (
        [{**DRIVE, "id": "other"}],
        [DRIVE, DRIVE],
        [{**DRIVE, "driveType": "personal"}],
    ):
        graph.responses[DRIVES] = {"value": drives}
        with pytest.raises(ValueError, match="sharepoint_library_invalid"):
            graph.run("reconcile", LIBRARY)
        assert graph.calls[-1][0] == DRIVES


def test_only_matching_delegated_versions(graph):
    files, source = graph.responses, graph.source
    files.update(library_files())
    host = urlsplit(source["settings"]["api_endpoint"]).netloc
    versions = {}
    for version in ("1", "2"):
        files[ITEM]["eTag"] = version
        page, file = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert not page["readers"] and not file["readers"]
        versions[version] = [(row["root_id"], row["source_revision"]) for row in (page, file)]
    assert versions["1"][1] != versions["2"][1]

    # The file text is identical in every view. A broken library scan also revokes pages.
    states = ("1", "2", "draft", "old-page", "wrong-user", "partial")
    for indexed, primary, alice, bob in product(versions, versions, states, states):
        files[ITEM]["eTag"] = primary
        readers = []
        matching = []
        for (token, uid), state in zip(USERS.items(), (alice, bob), strict=True):
            view = graph.views[token]
            view.clear()
            view["/v1.0/me"] = graph_object(
                "user", id=ID if state == "wrong-user" else uid, accountEnabled=True
            )
            if state == "partial":
                view[DRIVES] = {"value": [DRIVE], "partial": True}
            elif state == "draft":
                view[LIST] = {"value": [DRAFT]}
            elif state == "old-page":
                old = dict(PAGE, publishingState=dict(PAGE["publishingState"], versionId="1.0"))
                view[LIST] = {"value": [old]}
                view[DETAIL] = {**files[DETAIL], **old}
            elif state in versions:
                item = dict(files[ITEM], eTag=state)
                view[CHILDREN] = {"value": [item]}
                view[ITEM] = item
                readers.append(f"usr:graph:{host}:{uid}")
            if state in (primary, "draft", "old-page") and indexed == primary:
                matching.append(f"usr:graph:{host}:{uid}")
        known = iter([versions[indexed]])
        api = runtime.open_connector(
            source, revision_view=(None, lambda known=known: next(known, []))
        )
        grants = {row.root_id: row.readers for row in next(api.permissions(None)).documents}
        assert grants == {page["root_id"]: tuple(readers), file["root_id"]: tuple(matching)}

    # Microsoft marks the indexed file as malware. Only the file loses its readers.
    for token, uid in USERS.items():
        graph.views[token] = {"/v1.0/me": graph_object("user", id=uid, accountEnabled=True)}
    files[ITEM].update(eTag="1", malware=graph_object("malware"))
    del files[ITEM + "/content"]
    known = iter([versions["1"]])
    api = runtime.open_connector(source, revision_view=(None, lambda: next(known, [])))
    grants = {row.root_id: row.readers for row in next(api.permissions(None)).documents}
    everyone = tuple(f"usr:graph:{host}:{uid}" for uid in USERS.values())
    assert grants == {page["root_id"]: everyone, file["root_id"]: ()}


SITES = "/v1.0/sites/getAllSites"
MORE = "/v1.0/sites/oneDrive.getAllSites"
GROUPS = "/v1.0/groups"
GROUP_SITE = f"{GROUPS}/{ID}/sites/root"
DELTA = "/v1.0/drives/b!docs/root/delta"


def site_lists(graph):
    files = graph.responses
    endpoint = graph.source["settings"]["api_endpoint"]
    files[SITES] = {"value": [], "@odata.nextLink": endpoint + MORE + "?$skiptoken=a%2Bb"}
    files[MORE] = {"value": [dict(files[SITE_PATH], isPersonalSite=False)]}
    files[GROUPS] = {"value": [{"id": ID, "visibility": "Public"}]}
    files[GROUP_SITE] = {"id": SITE}


def multi(graph, **scope):
    settings = graph.source["settings"]
    endpoint = settings["api_endpoint"]
    files = graph.responses
    files.update(library_files())
    files[DRIVES] = {"value": [DRIVE]}
    site_lists(graph)
    files[DELTA] = {
        "value": [DRIVE_ROOT, files[ITEM]],
        "@odata.deltaLink": endpoint + DELTA + "?token=end",
    }
    known = {}

    def source():
        return scan("sharepoint", settings, {"sites": ["*"], **scope}, known)

    def sync():
        graph.calls.clear()
        rows = [row for batch in source().content(None) for row in batch.changes.to_pylist()]
        for row in rows:
            if row["op"] == "delete":
                del known[row["root_id"]]
            else:
                known[row["root_id"]] = row["source_revision"]
        return rows

    return source, sync, known


if __name__ == "__main__":
    with graph_server([]) as server:
        server.responses.update(library_files())
        site_lists(server)
        server.responses[GROUPS]["value"][0]["visibility"] = "Private"
        print(json.dumps({"endpoint": server.source["settings"]["api_endpoint"]}), flush=True)
        sys.stdin.read()


def test_site_selection(graph):
    schema = Draft202012Validator(Scope.json_schema())
    for bad in (
        {},
        {"sites": []},
        {"sites": ["docs"]},
        {"sites": ["*"], "library": LIBRARY},
        *(
            {"site_id": SITE, key: value}
            for key, value in (("sites", ["*"]), ("include_documents", False), ("exclude", []))
        ),
    ):
        assert not schema.is_valid(bad)
        with pytest.raises(ConfigError):
            Scope.parse(bad)
    scope = {
        "sites": ["/sites/*", "/sites/intranet", "/personal/user", "/sites/personal"],
        "exclude": ["/sites/social-*"],
        "include_documents": False,
    }
    assert schema.is_valid(scope)
    with pytest.raises(ConfigError, match="fixed"):
        runtime.open_connector(dict(graph.source, scope=scope))
    source, _, _ = multi(graph, **scope)
    files = graph.responses
    drives = {}
    for i, name in enumerate(
        ("private", "unknown", "groupless", "social-a", "intranet", "personal", "missing", "user"),
        1,
    ):
        site = SITE[:-1] + format(i + 2, "x")
        url = (
            URL.removesuffix("/sites/docs") + ("/personal/" if name == "user" else "/sites/") + name
        )
        info = {"id": site, "webUrl": url, "isPersonalSite": name == "personal"}
        if name == "missing":
            del info["isPersonalSite"]
        files[SITES]["value"].append(info)
        if name in ("private", "unknown", "social-a"):
            group = ID[:-1] + str(i)
            row = {"id": group}
            if name != "unknown":
                row["visibility"] = "Private" if name == "private" else "Public"
            files[GROUPS]["value"].append(row)
            files[f"{GROUPS}/{group}/sites/root"] = {"id": site}
        drives[name] = DRIVES.replace(SITE, site)
        if name in ("intranet", "private", "unknown", "groupless"):
            files[LIST.replace(SITE, site)] = files[drives[name]] = {"value": []}
        if name == "intranet":
            intranet = LIST.replace(SITE, site)
    skipped = {}
    config = dict(graph.source, scope=scope, permissions="fixed", readers=["grp:testkit"])
    check = check_source("sharepoint", config["settings"], scope)
    assert check == {"t": "done", "count": 3}
    assert [path for path, _ in graph.calls] == [
        SITES,
        MORE,
        GROUPS,
        GROUP_SITE,
        f"{GROUPS}/{ID[:-1]}4/sites/root",
    ]
    graph.calls.clear()
    list(runtime.run(config, "content", None, skipped=skipped))
    assert skipped == {"unread_parts": {"unreadable": 3}}
    assert (MORE, {"$skiptoken": ["a+b"]}) in graph.calls
    assert [
        path
        for path, _ in graph.calls
        if path.startswith("/v1.0/sites/") and path not in (SITES, MORE)
    ] == [
        intranet,
        drives["intranet"],
        LIST,
        LIST,
        DETAIL,
        DRIVES,
    ]
    assert len([p for p, _ in graph.calls if p.endswith("/sites/root")]) == 2

    graph.calls.clear()
    config["scope"] = {
        "sites": ["*", "/sites/private", "/sites/unknown", "/sites/groupless"],
        "exclude": ["/sites/social-*"],
    }
    skipped.clear()
    assert check_source("sharepoint", config["settings"], config["scope"]) == {
        "t": "done",
        "count": 1,
    }
    graph.calls.clear()
    list(runtime.run(config, "content", None, skipped=skipped))
    assert skipped == {"unread_parts": {"unreadable": 1}}
    assert {path for path, _ in graph.calls if path.endswith("/drives")} == {
        DRIVES,
        drives["private"],
        drives["unknown"],
        drives["groupless"],
    }
    graph.calls.clear()
    config["scope"] = {"sites": ["/sites/doc-*", "/sites/intranet"]}
    with pytest.raises(ValueError, match="sharepoint_site_invalid"):
        list(runtime.open_connector(config).content(None))
    assert [p for p, _ in graph.calls] == [SITES, MORE]
    endpoint = graph.source["settings"]["api_endpoint"]
    for link in (
        "https://other.invalid" + MORE,
        endpoint.replace("http:", "https:") + MORE,
        endpoint + GROUPS,
    ):
        files[SITES]["@odata.nextLink"] = link + "?page=2"
        graph.calls.clear()
        with pytest.raises(ValueError, match="graph_next_link_invalid"):
            list(source().content(None))
        assert [p for p, _ in graph.calls] == [SITES]


def test_check_requires_complete_site_selection(graph):
    multi(graph)
    settings = graph.source["settings"]
    files = graph.responses
    answers = graph.views["synthetic"] = {}

    def check(**scope):
        graph.calls.clear()
        return check_source("sharepoint", settings, {"sites": ["*"], **scope})

    assert check() == {"t": "done", "count": 0}
    for path, response in (
        (MORE, {"value": [], "partial": True}),
        (GROUPS, {"value": [], "truncated": True}),
        (GROUPS, {"value": [], "@odata.count": 1}),
        (GROUPS, {"value": [{"id": "invalid"}]}),
        (GROUP_SITE, {"id": SITE, "partial": True}),
        (GROUP_SITE, {"id": "invalid"}),
        (GROUP_SITE, 403),
        (GROUP_SITE, 503),
        (SITES, 401),
    ):
        answers[path] = response
        assert check()["t"] == "failed"
        assert graph.calls[-1][0] == path
        answers.clear()
    answers[GROUP_SITE] = 404
    assert check() == {"t": "done", "count": 1}
    answers.clear()
    for i in range(5):
        group = ID[:-1] + str(i + 4)
        files[GROUPS]["value"].append({"id": group, "visibility": "Public"})
        files[f"{GROUPS}/{group}/sites/root"] = {"id": SITE[:-1] + str(i + 4)}
        if i == 3:
            assert check() == {"t": "done", "count": 0}
            assert len(graph.calls) == 8
    assert check() == {"t": "limited", "count": 0}
    assert len(graph.calls) == 8
    assert check(sites=["/personal/user"])["t"] == "failed"
    assert not graph.calls


def test_named_site_and_documents(graph):
    _, sync, _ = multi(graph, sites=["/sites/docs", "/personal/user"], include_documents=True)
    files = graph.responses
    files["/v1.0/sites/root"] = {"webUrl": "https://contoso.sharepoint.com"}
    files["/v1.0/sites/contoso.sharepoint.com:/sites/docs"] = files[MORE]["value"][0]
    scope = {"sites": ["/sites/docs", "/personal/user"], "include_documents": True}
    assert check_source("sharepoint", graph.source["settings"], scope) == {"t": "done", "count": 0}
    assert [path for path, _ in graph.calls] == [
        "/v1.0/sites/root",
        "/v1.0/sites/contoso.sharepoint.com:/sites/docs",
    ]
    graph.views["synthetic"] = {graph.calls[-1][0]: 403}
    assert (
        check_source("sharepoint", graph.source["settings"], scope)["cause"] == "permission_missing"
    )
    graph.views["synthetic"].clear()
    content = word("Čtení 東京")
    files[ITEM].update(name="Guide.DOCX", size=len(content))
    files[ITEM + "/content"] = content
    [_, doc] = sync()
    assert doc["sections"][0]["text"] == "Guide.DOCX\n\nČtení 東京"
    assert not any(p in (SITES, GROUPS) or "/personal/" in p for p, _ in graph.calls)
    _, sync, _ = multi(graph, sites=["/sites/docs"], include_documents=False)
    files[ITEM].update(name="Guide.DOCX", size=len(content))
    [page] = sync()
    assert ":page:" in page["root_id"] and (ITEM + "/content", {}) not in graph.calls


def add_site(files):
    other = SITE[:-1] + "9"
    group = USERS["alice"]
    files[GROUPS]["value"].append({"id": group, "visibility": "public"})
    files[f"{GROUPS}/{group}/sites/root"] = {"id": other}
    files[MORE]["value"].append({"id": other, "webUrl": URL + "2", "isPersonalSite": False})
    other_list = LIST.replace(SITE, other)
    files[other_list] = {"value": [PAGE]}
    files[DETAIL.replace(SITE, other)] = dict(
        files[DETAIL], webUrl=URL + "2/page", parentReference={"siteId": other}
    )
    files[DRIVES.replace(SITE, other)] = {"value": []}
    return other


@pytest.mark.parametrize("status", [403, 500])
@pytest.mark.parametrize("change", ["exclude", "private", "unlisted", "personal"])
def test_unrelated_group_failure_does_not_prevent_removal(graph, monkeypatch, status, change):
    monkeypatch.setattr("time.sleep", lambda _: None)
    exclude = []
    source, sync, known = multi(graph, exclude=exclude)
    files = graph.responses
    broken = add_site(files)
    sync()
    kept = f"sharepoint:{broken}:page:{ID}"
    removed = known.keys() - {kept}
    assert len(removed) == 2 and kept in known
    graph.views["synthetic"] = {f"{GROUPS}/{USERS['alice']}/sites/root": status}
    if change == "exclude":
        exclude.append("/sites/docs")
    elif change == "private":
        files[GROUPS]["value"][0]["visibility"] = "Private"
    elif change == "unlisted":
        files[MORE]["value"].pop(0)
        files[GROUPS]["value"].pop(0)
    else:
        files[MORE]["value"][0]["isPersonalSite"] = True
    assert set(next(source().listing(None)).root_ids) == {kept}
    assert {row["root_id"] for row in sync() if row["op"] == "delete"} == removed
    assert [p for p, _ in graph.calls].count(SITES) == 2
    assert set(known) == {kept}


def test_failed_named_path_does_not_keep_excluded_site(graph, monkeypatch):
    exclude = []
    source, sync, known = multi(graph, sites=["/sites/docs", "/sites/docs2"], exclude=exclude)
    files = graph.responses
    broken = add_site(files)
    files["/v1.0/sites/root"] = {"webUrl": "https://contoso.sharepoint.com"}
    path = "/v1.0/sites/contoso.sharepoint.com:/sites/docs"
    files[path], files[path + "2"] = files[MORE]["value"]
    files[SITE_PATH] = files[path]
    files[SITE_PATH.replace(SITE, broken)] = files[path + "2"]
    sync()
    exclude.append("/sites/docs")
    graph.views["synthetic"] = {path + "2": 403}
    # Each walk takes two requests. The two missing site IDs share the same budget.
    with monkeypatch.context() as patch:
        patch.setattr("time.sleep", lambda _: None)
        for cap in (3, 5):
            patch.setattr("fyrr_connectors._http.MAX_PAGES", cap)
            for walk in (source().content, source().listing):
                # The fifth call fails, leaving no budget to retry it.
                graph.views["synthetic"][SITE_PATH] = [500, files[path]]
                graph.views["synthetic"][SITE_PATH.replace(SITE, broken)] = [500, files[path + "2"]]
                graph.calls.clear()
                with pytest.raises(ValueError, match="request_limit"):
                    list(walk(None))
                assert len(graph.calls) == cap
        graph.views["synthetic"] = {path + "2": 403}
    assert set(next(source().listing(None)).root_ids) == {f"sharepoint:{broken}:page:{ID}"}
    assert len(sync()) == 2
    assert set(known) == {f"sharepoint:{broken}:page:{ID}"}
    assert set(next(source().listing(None)).root_ids) == known.keys()
    assert not any(p in (SITES, GROUPS, path) for p, _ in graph.calls)
    # A single successful walk of a now empty site cannot confirm deletion.
    files[LIST.replace(SITE, broken)] = {"value": []}
    graph.views["synthetic"] = {path + "2": [files[path + "2"], 403]}
    assert not sync()


def test_group_without_root_does_not_block_removal(graph):
    source, sync, known = multi(graph)
    files = graph.responses
    other = add_site(files)
    sync()
    graph.views["synthetic"] = {GROUP_SITE: 404}
    files[GROUPS]["value"][1]["visibility"] = "Private"
    assert len(sync()) == 3 and not known
    check = source()
    assert not next(check.listing(None)).root_ids
    assert check._unread_counts() == {"unreadable": 2}
    assert not any(p == LIST.replace(SITE, other) for p, _ in graph.calls)


@pytest.mark.parametrize("status,reason", [(404, "not_found"), (423, "unreadable")])
@pytest.mark.parametrize("part", [LIST, DRIVES, DELTA], ids=["pages", "drives", "delta"])
def test_missing_or_locked_part(graph, status, reason, part):
    source, sync, known = multi(graph)
    files = graph.responses
    healthy = add_site(files)
    sync()
    graph.views["synthetic"] = {part: status}
    files[DETAIL.replace(SITE, healthy)]["title"] = "Updated"
    [changed] = sync()
    assert changed["root_id"] == f"sharepoint:{healthy}:page:{ID}"
    check = source()
    assert set(next(check.listing(None)).root_ids) == known.keys()
    assert len(known) == 3 and check._unread_counts() == {reason: 1}


@pytest.mark.parametrize("part", [SITES, GROUPS, DRIVES], ids=["sites", "groups", "drives"])
def test_empty_discovery_keeps_only_affected_roots(graph, part):
    source, sync, known = multi(graph)
    files = graph.responses
    saved = files[part]
    files[part] = {"value": []}
    assert next(source().listing(None)).complete
    assert len(sync()) == (1 if part == DRIVES else 0)
    files[part] = saved
    sync()
    assert len(known) == 2

    files[part] = {"value": []}
    [listing] = source().listing(None)
    assert not listing.complete and set(listing.root_ids) == known.keys()
    assert not sync()
    files[part] = saved
    assert not sync() and next(source().listing(None)).complete

    # An empty first page with a continuation is not an empty collection.
    endpoint = graph.source["settings"]["api_endpoint"]
    first = {"value": [], "@odata.nextLink": endpoint + part + "?more"}
    files[part] = [first, saved] * 2
    assert next(source().listing(None)).complete
    files[part] = [first, {"value": [], "partial": True}]
    with pytest.raises(ValueError, match="graph_response_invalid"):
        next(source().listing(None))
    assert len(known) == 2

    # The empty list protects only its own scope, even on a single walk.
    if part == DRIVES:
        files[LIST] = {"value": []}
        files[DRIVES] = [{"value": []}, {"value": [dict(DRIVE, driveType="personal")]}] * 2
        [listing] = source().listing(None)
        assert listing.complete and set(listing.root_ids) == {
            f"sharepoint:{SITE}:file:b!docs:01ABC"
        }
        [removed] = sync()
        assert removed["op"] == "delete" and ":page:" in removed["root_id"]
        files[DRIVES] = {"value": [dict(DRIVE, driveType="personal")]}
        [removed] = sync()
        assert removed["op"] == "delete" and ":file:" in removed["root_id"]


def test_discover_and_confirm_private_site(graph, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _: None)
    source, sync, known = multi(graph)
    files = graph.responses
    page, file = sync()
    assert page["root_id"] == f"sharepoint:{SITE}:page:{ID}"
    assert file["root_id"] == f"sharepoint:{SITE}:file:b!docs:01ABC"
    other = add_site(files)
    other_list = LIST.replace(SITE, other)
    files[DRIVES]["value"].append(dict(DRIVE, id="second"))
    second = DELTA.replace("b!docs", "second")
    other_item = ITEM.replace("b!docs", "second")
    files[other_item] = dict(files[ITEM], parentReference={"driveId": "second", "id": "folder"})
    files[other_item + "/content"] = files[ITEM + "/content"]
    files[second] = {
        "value": [files[other_item]],
        "@odata.deltaLink": graph.source["settings"]["api_endpoint"] + second + "?token=end",
    }
    assert {r["root_id"] for r in sync()} == {
        f"sharepoint:{SITE}:file:second:01ABC",
        f"sharepoint:{other}:page:{ID}",
    }
    assert len(known) == 4

    for status in (403, 503):
        graph.views["synthetic"] = {other_list: status, DELTA: status}
        files[other_item]["eTag"] = str(status)
        [changed] = sync()
        assert ":second:" in changed["root_id"]
        check = source()
        [listing] = check.listing(None)
        assert set(listing.root_ids) == known.keys()
        assert check._unread_counts() == {
            ("forbidden" if status == 403 else "transient_failure"): 2
        }
    config = dict(
        graph.source, scope={"sites": ["*"]}, permissions="fixed", readers=["grp:testkit"]
    )
    assert not next(runtime.open_connector(config).listing(None)).complete
    graph.views["synthetic"] = {GROUP_SITE: 403}
    assert not sync() and not any(p == LIST for p, _ in graph.calls)
    graph.views["synthetic"] = {DELTA: 401}
    with pytest.raises(ValueError, match="http_failure"):
        sync()
    graph.views["synthetic"].clear()
    files[DELTA]["value"] = [DRIVE_ROOT]
    assert not sync()
    assert set(next(source().listing(None)).root_ids) == known.keys()
    public = files[GROUPS]
    private = {"value": [dict(public["value"][0], visibility="Private"), public["value"][1]]}
    files[GROUPS] = [private, public]
    assert not sync()
    files[GROUPS] = private
    assert {r["root_id"] for r in sync() if r["op"] == "delete"} == {
        page["root_id"],
        file["root_id"],
        f"sharepoint:{SITE}:file:second:01ABC",
    }
    assert [p for p, _ in graph.calls].count(SITES) == 2
    assert not any(p in (LIST, DRIVES, GROUP_SITE) for p, _ in graph.calls)


def test_full_delta_request_count(graph):
    source, sync, _ = multi(graph)
    files = graph.responses
    endpoint = graph.source["settings"]["api_endpoint"]
    folders = [
        {"id": str(i), "folder": {}, "parentReference": files[ITEM]["parentReference"]}
        for i in range(8000)
    ]
    final = files[DELTA]
    files[DELTA] = [
        {"value": folders[i : i + 200], "@odata.nextLink": endpoint + DELTA + f"?token={i}"}
        for i in range(0, len(folders), 200)
    ] + [final]
    assert len(sync()) == 2
    paths = [p for p, _ in graph.calls]
    assert len(paths) == 51 and paths.count(DELTA) == 41
    assert not any(path.endswith("/children") for path in paths)
    assert "token" not in next(q for p, q in graph.calls if p == DELTA)
    # A duplicate in the initial walk takes its last state. Never download a
    # tombstone, shortcut or superseded version.
    token_path = DELTA.replace("/root/delta", "/delta(token=next)")
    files[DELTA] = {
        "value": [dict(files[ITEM], eTag="old"), dict(files[ITEM], id="gone")],
        "@odata.nextLink": endpoint + token_path,
    }
    files[token_path] = {
        **final,
        "value": [files[ITEM], {"id": "gone", "deleted": {}}, {"id": "remote", "remoteItem": {}}],
    }
    assert not sync()
    assert graph.calls[-1] == (token_path, {})
    files[DELTA] = {"value": [files[ITEM]]}
    with pytest.raises(ValueError, match="graph_response_invalid"):
        list(source().content(None))
