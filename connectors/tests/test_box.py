"""Box folder scans through the installed provider and a loopback API."""

import sys
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter

from fyrr_connectors import _http, runtime, testkit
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


@pytest.fixture
def box(monkeypatch):
    monkeypatch.setenv("FYRR_BOX_TOKEN", "synthetic")
    first = {
        "entries": [
            {"type": "folder", "id": "1", "name": "folder.txt"},
            {"type": "web_link", "id": "2", "name": "link.md"},
            {"type": "file", "id": "3", "name": "notes.txt.rtf"},
        ],
        "next_marker": NEXT,
    }
    last = {"entries": [FILE], "next_marker": None}
    bodies = {"/2.0/files/7/content": ("9", BODY)}

    views = {"Bearer synthetic": (first, last, bodies)}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            auth = self.headers.get("Authorization")
            if auth not in views:
                return self.send_json(401, {})
            start, end, files = views[auth]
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
                    if isinstance(data, str):
                        return self.send_json(
                            302, b"", {"Location": data, "Set-Cookie": "session=test"}
                        )
                    return self.send_json(200, data)
            self.send_json(400, {})

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_BOX_TOKEN"}}
        scope = {"folder_id": "42"}

        def run(kind="content"):
            return testkit.run_sync("box", kind, settings=settings, scope=scope)

        yield run, last, bodies, views, settings, scope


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
        "manual.pdf\n\nDocument number 42",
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
    with pytest.raises(ValueError, match="document_worker_failed"):
        run()


def test_download_origin(box, monkeypatch):
    run, _, bodies, _, settings, _ = box
    with monkeypatch.context() as patch:
        patch.setitem(settings, "api_endpoint", "http://box.invalid")
        with pytest.raises(ValueError, match="invalid_api_endpoint"):
            run()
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
