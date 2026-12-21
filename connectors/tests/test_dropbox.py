"""Dropbox folder scans through the installed provider and a loopback API."""

import json
import sys
from dataclasses import asdict
from itertools import product

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.dropbox.config import Scope

FOLDER = "/Team/Příručky"
LIST = "/2/files/list_folder"
DOWNLOAD = "/2/files/download"
BODY = "Žluťoučký 🦊".encode()


def file(name, **fields):
    return {".tag": "file", "name": name, "path_lower": f"{FOLDER}/{name}".lower(), **fields}


@pytest.fixture
def dropbox(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_DROPBOX", "synthetic")
    calls = []
    entry = file("Úvod.MD", id="id:a_B-1", rev="0123456789abc", size=len(BODY))
    first = {
        "entries": [
            {".tag": "folder", "name": "folder.txt"},
            file("ignore.jpg"),
            file("export.md", is_downloadable=False),
            file("link.txt", symlink_info={"target": "../private.txt"}),
        ],
        "cursor": "c+/=",
        "has_more": True,
    }
    last = {"entries": [entry], "cursor": "end", "has_more": False}
    download: dict = {"data": BODY, "metadata": {}, "status": 200}

    class Handler(JsonHandler):
        def do_POST(self):
            if self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(401, {})
            if self.path == DOWNLOAD:
                calls.append((self.path, json.loads(self.headers["Dropbox-API-Arg"])))
                metadata = {**entry, **download["metadata"]}
                metadata.pop(".tag", None)
                return self.send_json(
                    download["status"],
                    download["data"],
                    {"Dropbox-API-Result": json.dumps(metadata), "Location": "/leak"},
                )
            if self.path == "/leak":
                calls.append((self.path, {}))
                return self.send_json(200, {})
            calls.append((self.path, json.loads(self.read_body())))
            if self.path == LIST:
                return self.send_json(200, first)
            if self.path == LIST + "/continue":
                return self.send_json(200, last)
            self.send_json(404, {})

    with Serving(Handler) as server:

        def run(kind="content", *, documents=False, endpoint=None):
            return testkit.run_sync(
                "dropbox",
                kind,
                settings={
                    "api_endpoint": endpoint or server.endpoint,
                    "access_token": {"env": "FYRR_TEST_DROPBOX"},
                },
                scope={"folder_path": FOLDER, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, entry, last, download, calls


def test_direct_files_and_rename(dropbox):
    run, entry, _, _, calls = dropbox
    [change] = run()["changes"]
    assert calls == [
        (LIST, {"path": FOLDER, "recursive": False}),
        (LIST + "/continue", {"cursor": "c+/="}),
        (DOWNLOAD, {"path": "id:a_B-1"}),
    ]
    assert change["root_id"] == "dropbox:id:a_B-1"
    assert change["readers"] == ["grp:testkit"]
    assert change["metadata"] == {
        "title": "Úvod.MD",
        "source_uri": "dropbox:id:a_B-1",
        "source_type": "dropbox-file",
        "project": FOLDER,
        "labels": [],
    }
    assert change["sections"] == [{"text": "Úvod.MD\n\nŽluťoučký 🦊"}]
    entry.update(file("New.txt"))
    [renamed] = run()["changes"]
    assert renamed["root_id"] == change["root_id"]
    assert renamed["source_revision"] != change["source_revision"]
    listing = run("reconcile")
    assert listing["complete"] and listing["root_ids"] == [change["root_id"]]


@pytest.mark.parametrize(
    ("target", "change", "error"),
    [
        ("page", {"has_more": 0}, "dropbox_cursor_invalid"),
        ("page", {"has_more": True, "cursor": "c+/="}, "dropbox_cursor_invalid"),
        ("page", {"entries": None}, "dropbox_page_invalid"),
        ("entry", {"path_lower": "/other/úvod.md"}, "dropbox_entry_invalid"),
        ("entry", file("sub/úvod.md"), "dropbox_entry_invalid"),
        ("entry", {"size": True}, "dropbox_file_invalid"),
        ("entry", {"rev": ""}, "dropbox_file_invalid"),
        ("entry", {"id": "/other/file.txt"}, "dropbox_file_invalid"),
        ("metadata", {"rev": "abc123456"}, "dropbox_file_changed"),
        ("metadata", {"id": "id:other"}, "dropbox_file_changed"),
        ("metadata", {"path_lower": "/other/úvod.md"}, "dropbox_file_changed"),
        ("metadata", {"size": 0}, "dropbox_file_changed"),
        ("download", {"data": BODY[:-1]}, "dropbox_file_changed"),
        ("download", {"status": 307}, "http_failure"),
        ("metadata", {"symlink_info": {"target": "/other"}}, "dropbox_file_changed"),
        ("metadata", {"is_downloadable": False}, "dropbox_file_changed"),
    ],
)
def test_incomplete_listing(dropbox, target, change, error):
    run, entry, page, download, calls = dropbox
    targets = {"page": page, "entry": entry, "download": download, "metadata": download["metadata"]}
    targets[target].update(change)
    with pytest.raises(ValueError, match=f"^{error}$"):
        run("reconcile")
    assert all(path != "/leak" for path, _ in calls)
    if target in ("page", "entry"):
        assert not any(path == DOWNLOAD for path, _ in calls)


def test_quarantine_keeps_file_ids(dropbox):
    run, entry, _, download, calls = dropbox
    download["data"] = b"\xff" * entry["size"]
    [invalid] = run()["changes"]
    assert invalid["sections"] == [{"text": "\0"}]
    entry["size"] = testkit.DEFAULT_LIMITS.document_max_bytes + 1
    calls.clear()
    [large] = run()["changes"]
    assert large["root_id"] == invalid["root_id"]
    assert large["sections"] == [{"text": "\0"}]
    assert not any(path == DOWNLOAD for path, _ in calls)


def test_explicit_folder(dropbox):
    run, _, _, _, calls = dropbox
    with pytest.raises(ValueError, match="invalid_api_endpoint"):
        run(endpoint="http://example.invalid")
    assert not calls
    for path in ("", "/", "Docs", "id:folder", "/Docs/", "/Docs//a", "/.", "/Docs/..", "/ "):
        with pytest.raises(ConfigError, match="folder_path"):
            Scope.parse({"folder_path": path})


def test_optional_documents(dropbox, monkeypatch):
    run, entry, _, download, calls = dropbox
    entry.update(file("Notes.DOCX"))
    assert not run("reconcile")["root_ids"]
    assert not any(path == DOWNLOAD for path, _ in calls)
    for name, data, text in (
        ("Notes.DOCX", word("Žluťoučký 🦊"), "Notes.DOCX\n\nŽluťoučký 🦊"),
        ("Manual.pdf", pdf(), "Manual.pdf\n\nDocument number 42"),
        ("Bad.xlsx", b"broken", "\0"),
        ("Bad.pptx", b"broken", "\0"),
    ):
        entry.update(file(name), size=len(data))
        download["data"] = data
        [change] = run(documents=True)["changes"]
        assert change["sections"] == [{"text": text}]
    download["data"] = word("")
    entry.update(file("Notes.DOCX"), size=len(download["data"]))
    with monkeypatch.context() as patch:
        patch.setattr(sys, "executable", "/bin/false")
        with pytest.raises(ValueError, match="document_worker_failed"):
            run(documents=True)
    assert not run("reconcile", documents=True)["root_ids"]


def test_reader_revisions(monkeypatch):
    views = {}
    profiles = []
    for user in ("primary", "alice", "bob"):
        env = "FYRR_DROPBOX_" + user.upper()
        monkeypatch.setenv(env, user)
        if user != "primary":
            profiles.append({"user_id": user, "access_token": {"env": env}})

    class Handler(JsonHandler):
        def do_POST(self):
            state = views[self.headers["Authorization"].removeprefix("Bearer ")]
            rev = "012345678a" if state == "new" else "0123456789"
            data = b"redacted" if state == "redacted" else BODY
            entry = file("Notes.txt", id="id:a", rev=rev, size=len(data))
            if self.path == LIST:
                items = [] if state == "absent" else [entry]
                return self.send_json(200, {"entries": items, "cursor": "a", "has_more": True})
            if self.path == LIST + "/continue":
                if state == "failed":
                    return self.send_json(403, {})
                return self.send_json(200, {"entries": [], "cursor": "b", "has_more": False})
            assert self.path == DOWNLOAD
            self.send_json(200, data, {"Dropbox-API-Result": json.dumps(entry)})

    with Serving(Handler) as server:
        source = {
            "provider": "dropbox",
            "source_id": "docs",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_DROPBOX_PRIMARY"},
                "profiles": profiles,
            },
            "scope": {"folder_path": FOLDER},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known):
            pages = iter([list(known.items())])
            return runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(pages, []))
            )

        revisions = {}
        for state in ("old", "new"):
            views["primary"] = state
            [row] = next(scan({}).content(None)).changes.to_pylist()
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            revisions[state] = row["source_revision"]
        assert revisions["old"] != revisions["new"]

        personal = ("old", "new", "redacted", "absent", "failed")
        for published, primary, alice, bob in product(revisions, revisions, personal, personal):
            views.update(primary=primary, alice=alice, bob=bob)
            known = {"dropbox:id:a": revisions[published]}
            [grant] = next(scan(known).permissions(None)).documents
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user in ("alice", "bob")
                if views[user] == primary == published
            )
            assert grant.readers == expected
            assert grant.permission_revision.startswith(
                f"fyrr:proof:v1:{revisions[published]}:"
            ) == bool(expected)

        views.update(primary="new", alice="failed", bob="new")
        assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
        views["primary"] = "failed"
        with pytest.raises(ValueError, match="http_failure"):
            next(scan(known).permissions(None))
        profiles[1]["user_id"] = "alice"
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan(known)
