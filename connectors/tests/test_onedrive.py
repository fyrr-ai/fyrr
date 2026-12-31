"""OneDrive folder membership and version checks through loopback Microsoft Graph."""

import json
import sys
from contextlib import contextmanager
from urllib.parse import urlsplit

import pytest
import urllib3
from documents import PAGE_ONE, pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from jsonschema import Draft202012Validator

from fyrr_connectors import _http, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.onedrive import connector
from fyrr_connectors.onedrive.config import Scope

SCOPE = {"drive_id": "b!docs", "folder_id": "folder"}
BASE = "/v1.0/drives/b!docs/items"
CHILDREN = f"{BASE}/folder/children"
ITEM = f"{BASE}/01ABC"
CONTENT = f"{ITEM}/content"
BODY = "\ufeff# Úvod 東京".encode()


def graph_object(kind, **fields):
    return {"@odata.type": f"#microsoft.graph.{kind}", **fields}


DRIVE_ROOT = graph_object(
    "driveItem", id="folder", folder=graph_object("folder"), root=graph_object("root")
)
FILE = {
    "@odata.type": "#microsoft.graph.driveItem",
    "id": "01ABC",
    "name": "Příručka.MD",
    "file": {"@odata.type": "#microsoft.graph.file"},
    "parentReference": {
        "@odata.type": "#microsoft.graph.itemReference",
        "driveId": "b!docs",
        "id": "folder",
    },
    "size": len(BODY) + 1,  # SharePoint can rewrite a file on download.
    "eTag": '"v1"',
    "webUrl": "https://contoso.sharepoint.com/docs/guide.md",
    "lastModifiedDateTime": "2026-03-01T10:00:00Z",
}


@contextmanager
def graph_server():
    calls = []
    responses = {ITEM: FILE, CONTENT: BODY, CHILDREN: {"value": [FILE]}}

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            result = {
                "downloads": calls.count(CONTENT),
                "checks": calls.count(ITEM),
                "lists": calls.count(CHILDREN),
            }
            calls.clear()
            self.send_json(200, {"result": result})

        def do_GET(self):
            path = urlsplit(self.path).path
            calls.append(path)
            if self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(
                    401, {"error": {"code": "InvalidAuthenticationToken", "message": ""}}
                )
            if path not in responses:
                return self.send_json(404, {"error": {"code": "itemNotFound", "message": ""}})
            if isinstance(responses[path], tuple):
                length, body = responses[path]
                self.send_response_only(200)
                if length is not None:
                    self.send_header("Content-Length", str(length))
                self.end_headers()
                self.wfile.write(body)
                return None
            if isinstance(responses[path], str):
                return self.send_json(
                    302, b"", {"Location": responses[path], "Set-Cookie": "sid=test"}
                )
            self.send_json(200, responses[path])

    with Serving(Handler) as server:
        yield server, responses, calls


if __name__ == "__main__":
    with graph_server() as (server, *_):
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()


@pytest.fixture
def graph(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_ONEDRIVE", "synthetic")
    with graph_server() as (server, responses, calls):

        def run(kind="content", scope=SCOPE):
            return testkit.run_sync(
                "onedrive",
                kind,
                permissions="fixed",
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_TEST_ONEDRIVE"},
                },
                scope=scope,
            )

        yield run, responses, calls


def direct_files():
    return {
        "value": [
            graph_object(
                "driveItem", folder=graph_object("folder"), file=None, name="subfolder.txt"
            ),
            {**FILE, "package": graph_object("package")},
            {**FILE, "remoteItem": graph_object("remoteItem")},
            {**FILE, "deleted": graph_object("deleted")},
            {**FILE, "name": "notes.txt.pdf"},
            FILE,
        ]
    }


def test_direct_files(graph):
    run, responses, calls = graph
    responses[CHILDREN] = direct_files()
    [file] = run().documents[0]["body"]["changes"]
    assert calls == [CHILDREN, CONTENT, ITEM]
    assert file["root_id"] == "onedrive:b!docs:01ABC"
    assert file["readers"] == ["grp:testkit"]
    assert file["sections"][0]["text"] == "Příručka.MD\n\n# Úvod 東京"
    assert file["metadata"] == {
        "source_type": "onedrive-file",
        "source_uri": FILE["webUrl"],
        "title": FILE["name"],
        "project": "folder",
        "updated_at": FILE["lastModifiedDateTime"],
        "labels": [],
    }
    renamed = {**FILE, "name": "new.txt", "eTag": '"v2"'}
    responses[CHILDREN] = {"value": [renamed]}
    responses[ITEM] = renamed
    listing = run("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [file["root_id"]]

    # OneDrive Personal can return uppercase hex on creation and lowercase on lookup.
    drive = "0123456789abcdef"
    personal = dict(FILE, parentReference=dict(FILE["parentReference"], driveId=drive))
    responses.update(
        {
            CHILDREN.replace("b!docs", drive): {"value": [personal]},
            ITEM.replace("b!docs", drive): personal,
            CONTENT.replace("b!docs", drive): BODY,
        }
    )
    [item] = run(scope={**SCOPE, "drive_id": drive.upper()}).documents[0]["body"]["changes"]
    assert item["root_id"] == f"onedrive:{drive}:01ABC"


def test_unusable_files_are_quarantined(graph):
    run, responses, calls = graph
    good = dict(FILE, id="ok")
    responses.update({BASE + "/ok": good, BASE + "/ok/content": BODY})
    for change, body in (
        ({"size": 1}, b"\xff"),
        ({"size": 1}, b"a" * (_http.MAX_RESPONSE + 1)),
        ({"size": testkit.DEFAULT_LIMITS.document_max_bytes + 1}, None),
        ({"malware": {}}, None),
        ({"malware": {"description": "EICAR"}}, None),
    ):
        calls.clear()
        item = {**FILE, **change}
        responses.update({CHILDREN: {"value": [item]}, ITEM: item, CONTENT: body})
        with pytest.raises(ValueError, match="no_readable_items"):
            run()
        responses[CHILDREN]["value"].insert(0, good)
        [_, file] = run().documents[0]["body"]["changes"]
        assert file["sections"][0]["text"] == "\0"
        assert (CONTENT in calls) == (body is not None) and calls[-1] == ITEM
    # Without the mark, the same version of the file is read.
    item = {**FILE, "malware": None}
    responses.update({CHILDREN: {"value": [item]}, ITEM: item, CONTENT: BODY})
    [clean] = run().documents[0]["body"]["changes"]
    assert clean["sections"][0]["text"] != "\0"
    assert clean["source_revision"] != file["source_revision"]


def test_reject_incomplete_scan(graph, monkeypatch):
    run, responses, calls = graph
    for change in (
        {"id": "../other"},
        {"parentReference": {"driveId": "other", "id": "folder"}},
        {"parentReference": {"driveId": "b!DOCS", "id": "folder"}},
        {"file": None},
        {"size": True},
        {"size": -1},
        {"eTag": ""},
        {"webUrl": "http://example.org"},
        {"lastModifiedDateTime": "invalid"},
    ):
        responses[CHILDREN] = {"value": [{**FILE, **change}]}
        with pytest.raises(ValueError, match=r"^onedrive_(item|metadata)_invalid$"):
            run()
    assert CONTENT not in calls
    good = dict(FILE, id="ok")
    responses.update({BASE + "/ok": good, BASE + "/ok/content": BODY})
    for invalid in (
        {"name": "a\\b.txt"},
        {"name": "bad\x85.txt"},
        {"name": ""},
        {"file": None},
        {"file": None, "folder": {}, "error": {"code": "accessDenied"}},
        {"webUrl": "https://example.org/" + "a" * 4096},
    ):
        calls.clear()
        responses[CHILDREN] = {"value": [{**FILE, **invalid}, good]}
        bad, _ = run().documents[0]["body"]["changes"]
        assert bad["root_id"] == "onedrive:b!docs:01ABC" and bad["sections"][0]["text"] == "\0"
        assert calls == [CHILDREN, BASE + "/ok/content", BASE + "/ok"]
    responses[CHILDREN] = {"value": [FILE]}
    after_download: dict
    for after_download in (
        {"id": "another"},
        {"parentReference": {"driveId": "b!docs", "id": "private"}},
        {"eTag": '"v2"'},
        {"size": 1},
        {"malware": {}},
        {"remoteItem": graph_object("remoteItem")},
    ):
        responses[ITEM] = {**FILE, **after_download}
        with pytest.raises(ValueError, match=r"^onedrive_(item_invalid|file_changed)$"):
            run("reconcile")
        responses[CHILDREN]["value"].append(good)
        bad, other = run().documents[0]["body"]["changes"]
        assert bad["sections"][0]["text"] == "\0" and other["sections"][0]["text"] != "\0"
        responses[CHILDREN]["value"].pop()
    responses[ITEM] = FILE
    monkeypatch.setattr("time.sleep", lambda _: None)
    opened = urllib3.HTTPResponse.__init__

    def lenient(self, *args, **kwargs):  # The default of urllib3 1.26.
        opened(self, *args, **{**kwargs, "enforce_content_length": False})

    monkeypatch.setattr(urllib3.HTTPResponse, "__init__", lenient)
    # The answer is cut. Without its length, only the listed size can tell.
    for length, error in ((None, "onedrive_size_mismatch"), (len(BODY), "transport_failure")):
        responses[CONTENT] = (length, BODY[:-1])
        with pytest.raises(ValueError, match=f"^{error}$"):
            run()


def test_explicit_folder():
    schema = Draft202012Validator(Scope.json_schema())
    group = {"group_id": "11111111-1111-4111-8111-111111111111"}
    assert schema.is_valid(group) and Scope.parse(group).group_id
    for extra in ({"drive_id": "d"}, {"folder_id": "f"}, {"include_subfolders": False}):
        assert not schema.is_valid(group | extra)
        with pytest.raises(ConfigError):
            Scope.parse(group | extra)
    drive = {"drive_id": "b!docs"}
    assert schema.is_valid(dict(drive, include_subfolders=True))
    assert schema.is_valid(SCOPE) and not Scope.parse(SCOPE).include_subfolders
    assert not schema.is_valid(dict(SCOPE, folder_id="Root", include_subfolders=True))
    for scope in (drive, dict(drive, include_subfolders=False), dict(drive, include_subfolders=1)):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    for field, value in (
        ("drive_id", "a/b"),
        ("drive_id", "drive\n"),
        ("folder_id", "folder\n"),
        ("folder_id", "root"),
        ("folder_id", "../other"),
    ):
        with pytest.raises(ConfigError, match=field):
            Scope.parse({**SCOPE, field: value})


def test_tree_membership_and_bounds(graph, monkeypatch):
    run, responses, calls = graph
    scope = dict(SCOPE, include_subfolders=True)
    child = graph_object(
        "driveItem",
        id="sub",
        folder=graph_object("folder"),
        parentReference=FILE["parentReference"],
    )
    sub = BASE + "/sub/children"
    deep = dict(child, id="end", parentReference=dict(FILE["parentReference"], id="sub"))
    responses[CHILDREN] = {
        "value": [child, dict(child, id="skip", remoteItem=graph_object("remoteItem"))]
    }
    responses[sub] = {"value": [deep]}
    responses[BASE + "/end/children"] = {"value": []}
    assert not run().documents and calls == [CHILDREN]
    root = BASE.removesuffix("/items") + "/root"
    for extra in (
        {"parentReference": graph_object("itemReference", driveId="other")},
        {"remoteItem": graph_object("remoteItem")},
        {"id": "../other"},
    ):
        calls.clear()
        responses[root] = {**DRIVE_ROOT, **extra}
        with pytest.raises(ValueError, match="onedrive_item_invalid"):
            run(scope={"drive_id": "b!docs", "include_subfolders": True})
        assert calls == [root]
    for module, name, maximum in (
        (connector, "MAX_DEPTH", 2),
        (_http, "MAX_ENTRIES", 3),
        (_http, "MAX_PAGES", 3),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(module, name, maximum)
            calls.clear()
            assert not run(scope=scope).documents
            assert calls == [CHILDREN, sub, BASE + "/end/children"]
            patch.setattr(module, name, maximum - 1)
            with pytest.raises(ValueError, match="onedrive_tree_limit"):
                run(scope=scope)
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_ENTRIES", 1)
        with pytest.raises(ValueError, match="onedrive_tree_limit"):
            run(scope=scope)
        with pytest.raises(ValueError, match="document_limit"):
            run()
    child["folder"]["childCount"] = 2
    for fresh in (
        child,
        dict(child, id="other", folder=graph_object("folder", childCount=1)),
        dict(child, folder=graph_object("folder")),
        dict(child, folder=graph_object("folder", childCount=True)),
    ):
        calls.clear()
        responses[BASE + "/sub"] = fresh
        with pytest.raises(ValueError, match="graph_response_invalid"):
            run(scope=scope)
        assert calls == [CHILDREN, sub, BASE + "/sub"]
    child["folder"]["childCount"] = 1
    for change in (
        {"id": "folder"},
        {"id": "../other"},
        {"id": "root"},
        {"error": {"code": "accessDenied"}},
        {"file": {}},
        {"folder": "invalid"},
        {"parentReference": {"driveId": "other", "id": "sub"}},
        {"parentReference": FILE["parentReference"]},
    ):
        calls.clear()
        responses[sub] = {"value": [{**deep, **change}]}
        with pytest.raises(ValueError, match="onedrive_item_invalid"):
            run(scope=scope)
        assert calls == [CHILDREN, sub]


def test_document_extraction(graph, monkeypatch):
    run, responses, calls = graph
    scope = dict(SCOPE, include_documents=True)
    for name, data, expected in (
        ("guide.DOCX", word("Čtení 東京"), "guide.DOCX\n\nČtení 東京"),
        ("manual.pdf", pdf(), "manual.pdf\n\n[Page 1]\nDocument number 42"),
        ("bad.xlsx", b"invalid", "\0"),
        ("bad.pptx", b"invalid", "\0"),
    ):
        item = dict(FILE, name=name, size=len(data))
        responses.update({CHILDREN: {"value": [item]}, ITEM: item, CONTENT: data})
        calls.clear()
        assert not run().documents and calls == [CHILDREN]
        if expected == "\0":
            with pytest.raises(ValueError, match="no_readable_items"):
                run(scope=scope)
            other = dict(FILE, id="ok")
            responses.update({BASE + "/ok": other, BASE + "/ok/content": BODY})
            responses[CHILDREN]["value"].append(other)
        row = run(scope=scope).documents[0]["body"]["changes"][0]
        section = {"text": expected}
        if name.endswith(".pdf"):
            section["location"] = PAGE_ONE
        assert row["sections"] == [section]
    for name, data in (("blank.txt", b" \n"), ("empty.docx", word(""))):
        item = dict(FILE, name=name, size=len(data))
        responses.update({CHILDREN: {"value": [item]}, ITEM: item, CONTENT: data})
        listing = run("reconcile", scope).documents[-1]["body"]
        assert listing["complete"] and not listing.get("root_ids")
    monkeypatch.setattr(sys, "executable", "/bin/false")
    with pytest.raises(RuntimeError, match="document_worker_failed"):
        run(scope=scope)


def test_anonymous_download_redirect(graph, monkeypatch, tmp_path):
    run, responses, _ = graph
    netrc = tmp_path / "netrc"
    netrc.write_text("machine dl.sharepoint.com login ignored password unrelated")
    monkeypatch.setenv("NETRC", str(netrc))
    requests = []
    original = _http.session
    signed = "https://dl.sharepoint.com/download?sig=test"

    def answer(request):
        requests.append(request)
        # The body has the listed size: the answer does not give its length.
        return (302, b"", {"Location": signed}) if again else (200, BODY + b"\n", {})

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    again = False
    # An unselected download URL in the listing cannot override the redirect checks.
    responses[CHILDREN] = {"value": [{**FILE, "@microsoft.graph.downloadUrl": signed}]}
    for target in (
        "https://dl.sharepoint.com.invalid/path",
        "https://user@dl.sharepoint.com/path",
        "http://dl.sharepoint.com/path",
        "https://dl.files.1drv.com\\@other.invalid/path",
        "https://dl.my.microsoftpersonalcontent.com/path",
        "https://dl.sharepoint.com/../file",
        "https://dl.sharepoint.com/%2e%2e/file",
        "https://dl.sharepoint.com/%xx",
    ):
        responses[CONTENT] = target
        with pytest.raises(ValueError, match="invalid_download_redirect"):
            run()
    responses[CHILDREN] = {"value": [FILE]}
    for host in ("dl.sharepoint.com", "dl.files.1drv.com", "my.microsoftpersonalcontent.com"):
        responses[CONTENT] = signed.replace("dl.sharepoint.com", host)
        run()
        [request] = requests
        assert request.url == responses[CONTENT]
        assert "Authorization" not in request.headers and "Cookie" not in request.headers
        requests.clear()
    again = True
    with pytest.raises(ValueError, match="http_failure"):
        run()
    assert len(requests) == 1


def test_team_drives(monkeypatch, subtests):
    from file_scans import scan

    group, a, b = [f"{c * 8}-{c * 4}-{c * 4}-{c * 4}-{c * 12}" for c in "1ab"]
    scope = {"group_id": group}
    app = {"tenant_id": group, "client_id": group, "client_secret": {"env": "APP_KEY"}}
    settings = {"app": app}
    members = [
        graph_object(
            "user", id=u, accountEnabled=True, userType="Member", mail=f"{u[0]}@example.org"
        )
        for u in (a, b)
    ]
    listing = f"/v1.0/groups/{group}/members"
    replies = {listing: {"value": members}}
    calls = []
    known = {}
    for uid in (a, b):
        drive = "b!" + uid[0]
        item = dict(FILE, parentReference={"driveId": drive, "id": "folder"}, size=len(BODY))
        base = f"/v1.0/drives/{drive}"
        replies[f"/v1.0/users/{uid}/drives"] = {
            "value": [
                {"id": drive, "driveType": "business", "owner": {"user": {"id": uid.upper()}}}
            ]
        }
        replies[base + "/root/delta"] = {
            "value": [{"id": "dir", "folder": {}}],
            "@odata.nextLink": f"https://graph.microsoft.com{base}/root/delta?page=2",
        }
        replies[base + "/root/delta?page=2"] = {
            "value": [item, {"id": "shortcut", "remoteItem": {}}],
            "@odata.deltaLink": "unused",
        }
        replies[base + "/items/01ABC"] = item
        replies[base + "/items/01ABC/content"] = BODY

    def answer(request):
        url = urlsplit(request.url)
        if request.method == "POST":
            return 200, {"access_token": "synthetic", "expires_in": 3600}, {}
        if url.hostname == "my.files.1drv.com":
            calls.append("redirect")
            return 200, BODY, {}
        assert request.headers["Authorization"] == "Bearer synthetic"
        path = url.path + ("?page=2" if url.query == "page=2" else "")
        calls.append(path)
        reply = replies[path]
        if isinstance(reply, list):
            reply = reply.pop(0)
        if isinstance(reply, tuple):
            return reply
        if isinstance(reply, Exception):
            raise reply
        return (reply, {}, {}) if isinstance(reply, int) else (200, reply, {})

    original = _http.session

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setenv("APP_KEY", "synthetic")
    monkeypatch.setattr(_http, "session", session)

    def source():
        return scan("onedrive", settings, scope, known, readers=())

    def sync():
        return [r for batch in source().content(None) for r in batch.changes.to_pylist()]

    def grants(reader=None):
        reader = reader or source()
        return {r.root_id: r.readers for batch in reader.permissions(None) for r in batch.documents}

    def listed():
        return {r for batch in source().listing(None) for r in batch.root_ids}

    with pytest.raises(ConfigError, match="group_id"):
        scan("onedrive", settings, scope, known)
    with pytest.raises(ConfigError, match="group_id"):
        scan("onedrive", {"access_token": {"env": "TOKEN"}}, scope, known, readers=())
    rows = sync()
    assert len(rows) == 2 and all(not row["readers"] for row in rows)
    known.update((row["root_id"], row["source_revision"]) for row in rows)
    assert len(calls) == 12 and calls[:2] == [listing, listing]
    left, right = roots = [f"onedrive:{u}:b!{u[0]}:01ABC" for u in (a, b)]
    both = {r: (f"usr:graph:graph.microsoft.com:{u}",) for r, u in zip(roots, (a, b), strict=True)}
    calls.clear()
    assert grants() == both and len(calls) == 22
    assert not sync() and listed() == known.keys()
    for run in (sync, grants, listed):
        with monkeypatch.context() as patch:
            patch.setitem(replies, listing, [{"value": members}, {"value": members[:1]}])
            calls.clear()
            with pytest.raises(ValueError, match="group_changed"):
                run()
            assert calls == [listing, listing]

    drives = f"/v1.0/users/{a}/drives"
    delta = "/v1.0/drives/b!a/root/delta?page=2"
    owned = replies[drives]["value"][0]
    for path, broken in (
        (drives, 403),
        (drives, 404),
        (drives, {"value": []}),
        (drives, {"value": [dict(owned, owner={"user": {"id": b}})]}),
        (drives, {"value": [dict(owned, owner={})]}),
        (drives, {"value": [owned], "@odata.count": 2}),
        (delta, {**replies[delta], "@odata.count": 4}),
        (delta, 403),
        (delta, {"value": [FILE]}),
        (delta, {"value": [], "@odata.deltaLink": "unused"}),
        (delta, {"value": [FILE], "@odata.deltaLink": "unused"}),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(replies, path, broken)
            assert not sync() and listed() == known.keys()
            assert grants() == {left: (), right: both[right]}
    with monkeypatch.context() as patch:
        patch.setitem(replies, drives, {"value": [dict(owned, id="b!b")]})
        assert grants() == {left: (), right: ()}
        assert not sync() and listed() == known.keys()
    content = "/v1.0/drives/b!a/items/01ABC/content"
    # Keep the byte count and eTag so only the revision check can catch the edit.
    for path, broken in ((content, BODY.replace(b"vod", b"VOD")), (content, 403), (delta, 403)):
        with monkeypatch.context() as patch:
            patch.setitem(replies, path, [replies[path], broken])
            assert grants() == {left: (), right: both[right]}
    for path, fault, wait in (
        (delta, (429, {}, {"Retry-After": "2"}), 2),
        (drives, 503, 1),
        (content, TimeoutError(), 1),
    ):
        with subtests.test(fault=fault), monkeypatch.context() as patch:
            waits = []
            patch.setattr(_http.time, "sleep", waits.append)
            patch.setitem(replies, path, [fault, replies[path], replies[path]])
            calls.clear()
            assert grants() == both
            assert waits == [wait] and len(calls) == 23
            assert _http.check_budget.get() is None
    for elapsed, duration, waits in ((0, 0, [35]), (220, 0, []), (0, 30, [])):
        with subtests.test(elapsed=elapsed, duration=duration), monkeypatch.context() as patch:
            slept = []
            calls.clear()
            # Advance the clock only when the download reaches the HTTP adapter.
            patch.setattr(
                _http.time, "monotonic", lambda duration=duration: duration * calls.count(content)
            )
            patch.setattr(_http.time, "sleep", slept.append)
            patch.setattr(
                connector, "monotonic", lambda elapsed=elapsed: _http.time.monotonic() - elapsed
            )
            patch.setitem(replies, content, (429, {}, {"Retry-After": "35"}))
            reader = source()
            assert grants(reader) == {left: (), right: both[right]}
            assert slept == waits and not reader._unread_counts()
    with subtests.test("operation timeout"), monkeypatch.context() as patch:
        timeouts = []
        send = WorldAdapter.send

        def record(adapter, request, **kwargs):
            timeouts.append(kwargs["timeout"])
            return send(adapter, request, **kwargs)

        patch.setattr(WorldAdapter, "send", record)
        assert grants() == both
        last = timeouts[-1]
        last.start_connect()
        assert last.connect_timeout == 10 and last.read_timeout == 30
    for response, last_call in (
        ((302, {}, {"Location": "https://my.files.1drv.com/file"}), "redirect"),
        ([503, BODY], content),
    ):
        with subtests.test(last_call=last_call), monkeypatch.context() as patch:
            patch.setattr(_http.time, "sleep", lambda _: None)
            patch.setattr(_http, "MAX_PAGES", 12)
            patch.setitem(replies, listing, {"value": members[:1]})
            patch.setitem(replies, content, response)
            calls.clear()
            assert grants() == {left: (), right: ()}
            assert len(calls) == 7 and calls[-1] == last_call
    item_path = content.removesuffix("/content")
    sibling = dict(replies[item_path], id="second")
    sibling_root = left.replace("01ABC", "second")
    with monkeypatch.context() as extra:
        extra.setitem(replies, delta, dict(replies[delta], value=[replies[item_path], sibling]))
        extra.setitem(replies, item_path.replace("01ABC", "second"), sibling)
        extra.setitem(replies, content.replace("01ABC", "second"), BODY)
        [added] = sync()
        extra.setitem(known, sibling_root, added["source_revision"])
        for path, broken in (
            (content, 423),
            (item_path, dict(replies[item_path], eTag="edited")),
            (delta, dict(replies[delta], value=[dict(replies[item_path], webUrl=None), sibling])),
        ):
            with subtests.test(path=path), monkeypatch.context() as patch:
                patch.setitem(replies, path, broken)
                assert grants() == {left: (), sibling_root: both[left], right: both[right]}
                assert listed() == known.keys()
        for current, budget, readers in (
            (members[:1], 14, ()),
            ([members[0], dict(members[1], accountEnabled=False)], 14, ()),
            (members, 22, both[right]),
        ):
            with subtests.test(current=current), monkeypatch.context() as patch:
                patch.setitem(replies, listing, {"value": current})
                patch.setattr(_http, "MAX_PAGES", budget)
                calls.clear()
                reader = source()
                assert grants(reader) == {left: both[left], sibling_root: (), right: readers}
                assert reader._unread_counts() == {"document_limit": 1}
                assert len(calls) <= budget
    with subtests.test("deadline"), monkeypatch.context() as patch:
        patch.setattr(connector, "monotonic", lambda: _http.time.monotonic() - 600)
        reader = source()
        assert grants(reader) == {left: (), right: ()}
        assert reader._unread_counts() == {"document_limit": 2}
        assert _http.check_budget.get() is None
    for status in (403, 503):
        for new in (True, False):
            with subtests.test(status=status, new=new), monkeypatch.context() as patch:
                patch.setattr(_http.time, "sleep", lambda _: None)
                if new:
                    patch.delitem(known, left)
                else:
                    edited = dict(replies[item_path], eTag="new")
                    patch.setitem(replies, item_path, edited)
                    patch.setitem(replies, delta, dict(replies[delta], value=[edited]))
                patch.setitem(replies, content, status)
                calls.clear()
                batches = list(source().content(None))
                assert calls.count(content) == (6 if status == 503 else 1)
                patch.setitem(replies, content, BODY)
                rows = [
                    r
                    for batch in source().content(batches[-1].cursor)
                    for r in batch.changes.to_pylist()
                ]
                assert [r["root_id"] for r in rows] == [left]
                assert "東京" in rows[0]["sections"][0]["text"]
    system = dict(owned, id="b!system", system={})
    for first, last in ((system, owned), (owned, system)):
        with subtests.test(first=first["id"]), monkeypatch.context() as patch:
            patch.setitem(
                replies,
                drives,
                {
                    "value": [first],
                    "@odata.nextLink": f"https://graph.microsoft.com{drives}?page=2",
                },
            )
            patch.setitem(replies, drives + "?page=2", {"value": [last]})
            assert grants() == both
    with subtests.test("ambiguous"), monkeypatch.context() as patch:
        patch.setitem(replies, drives, {"value": [owned, dict(owned, id="b!other")]})
        assert grants() == {left: (), right: both[right]}
    for path in (drives, content):
        with subtests.test(auth=path), monkeypatch.context() as patch:
            patch.setitem(replies, path, 401)
            with pytest.raises(ValueError, match="http_failure"):
                grants()
            assert _http.check_budget.get() is None
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 1)
        with pytest.raises(ValueError, match="request_limit"):
            grants()
    for key in ("accountEnabled", "userType"):
        with monkeypatch.context() as patch:
            patch.delitem(members[0], key)
            assert grants() == {left: (), right: both[right]} and listed() == known.keys()
    members.pop(0)
    members[0]["accountEnabled"] = False
    assert grants() == {left: (), right: ()} and not listed()
    assert {row["root_id"] for row in sync() if row["op"] == "delete"} == known.keys()
