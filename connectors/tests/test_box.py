"""Box folder scans through the installed provider and a loopback API."""

import json
import sys
from contextlib import contextmanager
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from file_scans import scan

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors.box import connector
from fyrr_connectors.box.config import Scope
from fyrr_connectors.config import ConfigError

BODY = "\ufeff# Úvod\n東京".encode()
FILE = {
    "type": "file",
    "id": "7",
    "name": "Příručka.MD",
    "parent": {"id": "42"},
    "file_version": {"id": "9"},
    "size": len(BODY),
    "modified_at": "2026-03-01T10:00:00Z",
}
NEXT = "opaque+/="


@contextmanager
def box_server():
    calls = []
    pages = {}
    first = {
        "entries": [
            {"type": "folder", "id": "1", "name": "folder.txt", "parent": {"id": "42"}},
            {"type": "web_link", "id": "2", "name": "link.md"},
            {"type": "file", "id": "3", "name": "notes.txt.rtf"},
        ],
        "next_marker": NEXT,
    }
    last = {"entries": [FILE], "next_marker": None}
    bodies = {"/2.0/files/7/content": ("9", BODY)}

    views = {"Bearer synthetic": (first, last, bodies)}

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            result = {"lists": calls.count("items"), "downloads": calls.count("content")}
            calls.clear()
            self.send_json(200, {"result": result})

        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            auth = self.headers.get("Authorization")
            if auth not in views:
                status = {"Bearer denied-marker": 403, "Bearer limited-marker": 429}
                return self.send_json(status.get(auth, 401), {"error": "response-marker"})
            start, end, files = views[auth]
            identity, action = url.path.split("/")[-2:]
            calls.append(action)
            if action == "items":
                key = (identity, query.get("marker", [None])[0])
                page = pages.get((auth, *key), pages.get(key))
                if isinstance(page, list):
                    page = page.pop(0)
                if isinstance(page, int):
                    return self.send_json(page, {})
                if page is not None:
                    return self.send_json(200, page)
            if url.path == "/2.0/folders/42/items":
                if query == {"limit": ["1"], "fields": ["id"]}:
                    return self.send_json(200, {"total_count": 6})
                marker = query.pop("marker", [])
                if marker in ([], [NEXT]) and query == {
                    "usemarker": ["true"],
                    "fields": ["id,type,name,parent,file_version,size,modified_at"],
                }:
                    return self.send_json(200, end if marker else start)
            if url.path in files:
                version, data = files[url.path]
                if query == {"version": [version]}:
                    if isinstance(data, int):
                        return self.send_json(data, {})
                    if isinstance(data, str):
                        return self.send_json(
                            302, b"", {"Location": data, "Set-Cookie": "session=test"}
                        )
                    return self.send_json(200, data)
            self.send_json(400, {})

    with Serving(Handler) as server:
        yield server, last, bodies, views, pages, calls


if __name__ == "__main__":
    with box_server() as (server, _, _, views, _, _):
        views["Bearer alice"] = views["Bearer synthetic"]
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()


@pytest.fixture
def box_api():
    with box_server() as api:
        yield api


@pytest.fixture
def box(monkeypatch, box_api):
    monkeypatch.setenv("FYRR_BOX_TOKEN", "synthetic")
    server, last, bodies, views, *_ = box_api
    settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_BOX_TOKEN"}}
    scope = {"folder_id": "42"}

    def run(kind="content"):
        return testkit.run_sync("box", kind, settings=settings, scope=scope)

    return run, last, bodies, views, settings, scope


def test_app_renewal(monkeypatch, caplog, capsys):
    caplog.set_level("DEBUG")
    secret = "marker-secret+&="
    monkeypatch.setenv("FYRR_SECRET", secret)
    monkeypatch.setenv("FYRR_PERSONAL", "marker-personal")
    monkeypatch.setenv("FYRR_BOB", "marker-bob")
    app = dict(
        client_id="client",
        client_secret={"env": "FYRR_SECRET"},
        subject_type="enterprise",
        subject_id="42",
    )
    settings = {"app": app}
    personal = {"access_token": {"env": "FYRR_PERSONAL"}}
    scope = {"folder_id": "42"}
    calls = []
    issued = []
    now = 0
    login = api = 200
    invalid = None
    original = _http.session

    def answer(request):
        nonlocal now
        auth = request.headers.get("Authorization")
        if request.method == "POST":
            assert request.url == "https://api.box.com/oauth2/token"
            assert auth is None and "Cookie" not in request.headers
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert parse_qs(request.body) == {
                "grant_type": ["client_credentials"],
                "client_id": ["client"],
                "client_secret": [secret],
                "box_subject_type": [app["subject_type"]],
                "box_subject_id": ["42"],
            }
            if login != 200:
                return login, {"error": secret}, {}
            if invalid is not None:
                return 200, invalid, {}
            token = f"marker-issued-{len(issued)}"
            issued.append("Bearer " + token)
            return 200, {"access_token": token, "expires_in": 100}, {}
        url = urlsplit(request.url)
        assert url.netloc == "api.box.com"
        calls.append(auth)
        if api != 200 or auth == "Bearer marker-personal":
            return (401 if api == 200 else api), {"error": auth}, {"Retry-After": "0"}
        if url.path == "/2.0/folders/42/items":
            if "marker" not in parse_qs(url.query):
                if auth != "Bearer marker-bob":
                    now += 95
                return 200, {"entries": [], "next_marker": NEXT}, {}
            return 200, {"entries": [FILE], "next_marker": None}, {}
        assert url.path == "/2.0/files/7/content"
        if len(issued) == 2:
            return 401, {"error": auth}, {}
        return 200, BODY, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now, raising=False)
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    [batch] = scan("box", settings, scope, {}, readers=[]).content(None)
    [row] = batch.changes.to_pylist()
    first, second, third = issued
    assert calls == [first, second, second, third]
    assert row["root_id"] == "box:42:7"
    output = [row, batch.cursor]
    calls.clear()
    app["subject_type"] = "user"
    profiles = [
        {"user_id": "alice", **personal},
        {"user_id": "bob", "access_token": {"env": "FYRR_BOB"}},
    ]
    known = {row["root_id"]: row["source_revision"]}
    source = scan("box", settings | {"profiles": profiles}, scope, known, readers=[])
    [grant] = next(source.permissions(None)).documents
    assert list(grant.readers) == ["usr:profile:docs:bob"]
    assert calls.count("Bearer marker-bob") == 6
    assert calls.count("Bearer marker-personal") == 2
    assert len(issued) == 6
    monkeypatch.setenv("FYRR_PERSONAL", secret)
    with pytest.raises(ConfigError, match="dedicated token"):
        next(
            scan("box", settings | {"profiles": profiles}, scope, known, readers=[]).permissions(
                None
            )
        )

    for login, status, count, cause in [
        (400, 200, 0, "credential_refused"),
        (401, 200, 0, "credential_refused"),
        (403, 200, 0, "permission_missing"),
        (429, 200, 0, "rate_limited"),
        (500, 200, 0, "other"),
        (503, 200, 0, "other"),
        (200, 401, 2, "credential_refused"),
        (200, 403, 1, "permission_missing"),
        (200, 429, 6, "rate_limited"),
        (200, 500, 6, "other"),
        (200, 503, 6, "other"),
    ]:
        api = status
        calls.clear()
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            next(scan("box", settings, scope, {}).content(None))
        report = host._failure(failure.value)
        assert len(calls) == count and report["cause"] == cause
        assert (report["code"] == "box_token_refused") == (login in (400, 401))
        output.extend([str(failure.value), report])
    login = api = 200
    valid = {"access_token": "marker-issued", "expires_in": 100}
    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(valid).encode(),
        [],
        {},
        valid | {"error": secret},
        valid | {"access_token": "bad token"},
        *(valid | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5)),
    ):
        invalid = body
        with pytest.raises(ValueError, match=r"^box_token_invalid$") as failure:
            next(scan("box", settings, scope, {}).content(None))
        output.extend([str(failure.value), host._failure(failure.value)])
    for config in ({}, settings | personal, settings | {"api_endpoint": "https://other.test"}):
        with pytest.raises(ConfigError):
            scan("box", config, scope, {})
    output.extend([caplog.text, *capsys.readouterr()])
    assert "marker-" not in str(output)


def test_direct_versioned_files(box):
    run, last, bodies, *_ = box
    last["entries"].extend(
        [
            {**FILE, "id": "8", "name": "notes.txt", "size": 2},
            {**FILE, "id": "10", "name": "huge.txt", "size": 1 << 30},
        ]
    )
    bodies["/2.0/files/8/content"] = ("9", b"OK")
    md, txt, huge = run("content").documents[0]["body"]["changes"]
    assert md["root_id"] == "box:42:7"
    assert md["readers"] == txt["readers"] == ["grp:testkit"]
    assert md["sections"][0]["text"] == "Příručka.MD\n\n# Úvod\n東京"
    assert md["metadata"] == {
        "source_type": "box-file",
        "source_uri": "https://app.box.com/file/7",
        "project": "42",
        "title": FILE["name"],
        "updated_at": FILE["modified_at"],
        "labels": [],
    }
    assert txt["sections"][0]["text"] == "notes.txt\n\nOK"
    assert huge["sections"] == [{"text": "\0"}]
    last["entries"][0] = {**FILE, "name": "Manual.md"}
    bodies["/2.0/files/8/content"] = ("9", b"\xff!")
    changes = run("content").documents[0]["body"]["changes"]
    assert changes[0]["root_id"] == md["root_id"]
    assert changes[0]["source_revision"] != md["source_revision"]
    assert changes[1]["sections"] == [{"text": "\0"}]
    # An omitted or empty marker still needs a matching folder count.
    del last["next_marker"]
    last["limit"] = 3
    for end in ({}, {"next_marker": ""}):
        last.update(end)
        listing = run("reconcile").documents[-1]["body"]
        assert listing["complete"] and listing["root_ids"] == ["box:42:10", "box:42:7", "box:42:8"]


@pytest.mark.parametrize(
    ("page", "error"),
    [
        ({"entries": []}, "page_invalid"),
        ({"entries": [], "limit": 100}, "page_invalid"),
        ({"entries": [], "next_marker": None, "total_count": 1}, "page_invalid"),
        ({"entries": [], "next_marker": NEXT}, "marker_invalid"),
        ({"entries": [], "next_marker": "", "limit": 100}, "page_invalid"),
        ({"entries": [], "next_marker": None, "partial": True}, "page_invalid"),
        ({"entries": [FILE, FILE], "next_marker": None}, "item_invalid"),
        ({"entries": [FILE], "limit": 0, "next_marker": None}, "page_invalid"),
        ({"entries": [{"type": "file"}], "next_marker": None}, "item_invalid"),
        ({"entries": [{**FILE, "parent": {"id": "43"}}], "next_marker": None}, "file_invalid"),
        ({"entries": [{**FILE, "file_version": {}}], "next_marker": None}, "file_invalid"),
        ({"entries": [{**FILE, "id": "../7"}], "next_marker": None}, "item_invalid"),
        ({"entries": [{**FILE, "size": len(BODY) + 1}], "next_marker": None}, "size_mismatch"),
    ],
)
def test_incomplete_listing_fails(box, page, error):
    run, last, *_ = box
    last.clear()
    last.update(page)
    with pytest.raises(ValueError, match=f"^box_{error}$"):
        run("reconcile")


def test_explicit_folder():
    assert not Scope.parse({"folder_id": "42"}).include_subfolders
    assert Scope.parse({"include_subfolders": True}).folder_id is None
    for scope in ({}, {"include_subfolders": False}):
        with pytest.raises(ConfigError, match="folder_id"):
            Scope.parse(scope)
    for folder in ("0", "042", "\uff14\uff12", "42/items", "42?marker=a", "42\n"):
        with pytest.raises(ConfigError, match="folder_id"):
            Scope.parse({"folder_id": folder})


def test_document_extraction(box, monkeypatch):
    run, last, bodies, _, settings, scope = box
    samples = {
        "guide.DOCX": word("Čtení 東京"),
        "manual.pdf": pdf(),
        "broken.xlsx": b"invalid",
        "broken.pptx": b"invalid",
    }
    last["entries"].clear()
    for i, (name, data) in enumerate(samples.items(), 7):
        last["entries"].append(dict(FILE, name=name, id=str(i), size=len(data)))
        bodies[f"/2.0/files/{i}/content"] = ("9", data)
    assert not run().documents
    scope["include_documents"] = True
    rows = run().documents[0]["body"]["changes"]
    assert [row["sections"][0]["text"] for row in rows] == [
        "guide.DOCX\n\nČtení 東京",
        "manual.pdf\n\n[Page 1]\nDocument number 42",
        "\0",
        "\0",
    ]
    empty = word("")
    last["entries"] = [dict(last["entries"][0], size=len(empty))]
    bodies["/2.0/files/7/content"] = ("9", empty)
    known = {rows[0]["root_id"]: rows[0]["source_revision"]}
    pages = iter([list(known.items())])
    source = dict(
        source_id="eng",
        provider="box",
        permissions="fixed",
        readers=["grp:testkit"],
        settings=settings,
        scope=scope,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    connector = runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(pages, []))
    )
    [row] = next(connector.content(None)).changes.to_pylist()
    assert (row["op"], row["root_id"]) == ("delete", "box:42:7")
    monkeypatch.setattr(sys, "executable", "/bin/false")
    with pytest.raises(RuntimeError, match="document_worker_failed"):
        run()


def test_download_origin(box, monkeypatch):
    run, _, bodies, _, _, _ = box
    signed = "https://dl.boxcloud.com/opaque?sig=test"
    requests = []
    original = _http.session

    def answer(request):
        requests.append(request)
        return 200, BODY, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    for target in (
        "https://boxcloud.com.invalid/a",
        "https://user@dl.boxcloud.com/a",
        "http://dl.boxcloud.com/a",
    ):
        bodies["/2.0/files/7/content"] = ("9", target)
        with pytest.raises(ValueError, match="invalid_download_redirect"):
            run()
    bodies["/2.0/files/7/content"] = ("9", signed)
    run()
    [request] = requests
    assert request.url == signed
    assert "Authorization" not in request.headers and "Cookie" not in request.headers


def test_delegated_file_versions(box, monkeypatch):
    _, _, bodies, views, settings, scope = box
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_BOX_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    settings["profiles"] = profiles
    source = dict(
        source_id="eng",
        provider="box",
        permissions="sync",
        settings=settings,
        scope=scope,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    start = {"entries": [FILE], "next_marker": NEXT}
    end = {"entries": [], "next_marker": None}
    path = "/2.0/files/7/content"
    states = {
        "v9": (start, end, bodies),
        "v10": (
            dict(start, entries=[dict(FILE, file_version={"id": "10"})]),
            end,
            {path: ("10", BODY)},
        ),
        "redacted": (start, end, {path: ("9", b"x" * len(BODY))}),
        "partial": (start, {}, bodies),
    }
    revisions = {}
    for version in ("v9", "v10"):
        views["Bearer synthetic"] = states[version]
        [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[version] = row["source_revision"]
    assert revisions["v9"] != revisions["v10"]

    # A complete, identical view must match both the primary and the indexed version.
    for indexed, primary, alice, bob in product(revisions, revisions, states, states):
        views["Bearer synthetic"] = states[primary]
        views["Bearer alice"] = states[alice]
        views["Bearer bob"] = states[bob]
        revision = revisions[indexed]
        pages = iter([[("box:42:7", revision)]])
        api = runtime.open_connector(
            source, revision_view=(None, lambda pages=pages: next(pages, []))
        )
        [grant] = next(api.permissions(None)).documents
        expected = tuple(
            f"usr:profile:eng:{user}"
            for user, view in (("alice", alice), ("bob", bob))
            if view == primary == indexed
        )
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        runtime.open_connector(source)


def page(*items, marker=None):
    return {"entries": list(items), "next_marker": marker}


def child(identity, parent):
    return {"id": identity, "type": "folder", "name": "Tým 東京", "parent": {"id": parent}}


@pytest.fixture
def tree(box, box_api):
    _, _, bodies, _, settings, scope = box
    *_, pages, calls = box_api
    pages["1", None] = page(child("4", "1"))
    pages["4", None] = page(dict(FILE, id="8", parent={"id": "4"}))
    bodies["/2.0/files/8/content"] = ("9", BODY)
    known = {}

    def source(readers=("grp:testkit",)):
        calls.clear()
        return scan("box", settings, scope, known, readers=readers)

    return source, known, pages, scope, calls


def test_tree_moves_and_incomplete_walk(tree):
    source, known, pages, scope, calls = tree

    def sync():
        rows = [row for batch in source().content(None) for row in batch.changes.to_pylist()]
        for row in rows:
            if row["op"] == "delete":
                del known[row["root_id"]]
            else:
                known[row["root_id"]] = row["source_revision"]
        return [(row["op"], row["root_id"]) for row in rows]

    assert sync() == [("upsert", "box:42:7")]
    assert calls == ["items", "items", "content"]
    assert not sync() and calls == ["items", "items"]
    scope["include_subfolders"] = True
    assert sync() == [("upsert", "box:42:8")]
    assert not sync() and calls == ["items"] * 4
    pages["1", None] = page()
    pages["42", NEXT] = page(FILE, dict(child("4", "42"), name="Renamed"))
    assert not sync() and calls == ["items"] * 4
    pages["4", None] = page()
    pages["1", None] = page(dict(FILE, id="8", name="Moved.md", parent={"id": "1"}))
    assert sync() == [("upsert", "box:42:8")]
    [listing] = source().listing(None)
    assert listing.complete and list(listing.root_ids) == sorted(known)
    pages["1", None] = page(marker=NEXT)
    for failure, code in ((403, "http_failure"), (404, "http_failure"), ({}, "box_page_invalid")):
        pages["1", NEXT] = failure
        with pytest.raises(ValueError, match=code):
            next(source().content(None))
        with pytest.raises(ValueError, match=code):
            next(source().listing(None))
    # The first walk misses file 8, but the confirmation walk fails.
    pages["1", NEXT] = [page(), 403]
    with pytest.raises(ValueError, match="http_failure"):
        next(source().content(None))
    pages["1", NEXT] = page()
    assert sync() == [("delete", "box:42:8")]
    assert calls == ["items"] * 10
    del scope["folder_id"]
    pages["0", None] = page(child("42", "0"))
    known.clear()
    assert sync() == [("upsert", "box:0:7")]


def test_tree_bounds_and_checkpoint(tree, box, monkeypatch):
    source, _, pages, scope, calls = tree
    scope["include_subfolders"] = True
    for entry in (child("42", "1"), child("4", "99")):
        pages["1", None] = page(entry)
        with pytest.raises(ValueError, match="box_item_invalid"):
            list(source().content(None))
    pages["1", None] = page(child("4", "1"))
    for module, name, maximum, code in (
        (connector, "MAX_DEPTH", 2, "box_tree_limit"),
        (_http, "MAX_ENTRIES", 6, "box_tree_limit"),
        (_http, "MAX_PAGES", 6, "request_limit"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(module, name, maximum)
            assert sum(b.changes.num_rows for b in source().content(None)) == 2
            patch.setattr(module, name, maximum - 1)
            with pytest.raises(ValueError, match=code):
                list(source().content(None))

    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 3)
        pages["42", None] = page(*(child(str(i), "42") for i in range(1, 4)))
        with pytest.raises(ValueError, match="box_tree_limit"):
            list(source().content(None))
        assert calls == ["items"]
        del pages["42", None]

    # A blank file has no published revision. Resume without downloading it again.
    _, _, bodies, *_ = box
    bodies["/2.0/files/7/content"] = ("9", b" " * len(BODY))
    monkeypatch.setattr(_http, "MAX_PAGES", 5)
    batches = source().content(None)
    checkpoint = next(batches)
    assert not checkpoint.changes.num_rows
    with pytest.raises(ValueError, match="request_limit"):
        next(batches)
    [batch] = source().content(checkpoint.cursor)
    assert batch.changes["root_id"].to_pylist() == ["box:42:8"]
    assert calls.count("content") == 1


def test_tree_readers(tree, box, monkeypatch):
    source, known, pages, scope, calls = tree
    _, _, bodies, views, settings, *_ = box
    scope["include_subfolders"] = True
    monkeypatch.setenv("ALICE", "alice")
    settings["profiles"] = [{"user_id": "alice", "access_token": {"env": "ALICE"}}]
    start, end, _ = views["Bearer synthetic"]
    personal = bodies.copy()
    views["Bearer alice"] = start, end, personal

    def index():
        known.clear()
        for batch in source(()).content(None):
            for row in batch.changes.to_pylist():
                known[row["root_id"]] = row["source_revision"]

    def grants():
        return {doc.root_id: doc.readers for doc in next(source(()).permissions(None)).documents}

    index()
    reader = ("usr:profile:docs:alice",)
    assert grants() == dict.fromkeys(known, reader)
    assert calls.count("content") == 4
    direct = {"box:42:7": reader, "box:42:8": ()}
    for status in (403, 404):
        pages["Bearer alice", "4", None] = status
        assert grants() == direct
        # A denial on the last page must discard even the first page.
        pages["Bearer alice", "4", None] = dict(pages["4", None], next_marker=NEXT)
        pages["Bearer alice", "4", NEXT] = status
        assert grants() == direct
    del pages["Bearer alice", "4", None]
    personal["/2.0/files/8/content"] = ("9", 403)
    assert grants() == direct
    personal.update(bodies)
    pages["Bearer alice", "42", None] = 403
    assert grants() == {"box:42:7": (), "box:42:8": reader}
    pages["4", None] = 403
    with pytest.raises(ValueError, match="http_failure"):
        grants()

    # Each account has a different root. Check the shared folder directly.
    del scope["folder_id"]
    pages["0", None] = page(child("42", "0"))
    pages["Bearer alice", "0", None] = page(child("99", "0"))
    pages["4", None] = page(dict(FILE, id="8", parent={"id": "4"}))
    index()
    assert grants() == {"box:0:7": (), "box:0:8": reader}
