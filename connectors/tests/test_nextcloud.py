"""Loopback Nextcloud WebDAV through the installed provider and Arrow contract."""

import sys
from base64 import b64encode
from contextlib import contextmanager
from dataclasses import asdict
from itertools import product
from urllib.parse import quote
from xml.etree import ElementTree as ET

import pytest
from documents import PAGE_ONE, pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from file_scans import (
    TALK,
    check_blank_retry,
    check_quarantine,
    only_quarantined,
    scan,
    talk_sections,
)

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.nextcloud import connector
from fyrr_connectors.nextcloud.config import Scope, Settings

FOLDER = "Tým/Notes & plans"
BASE = "/remote.php/dav/files/alice/" + quote(FOLDER) + "/"
TREE = {"folder": FOLDER, "include_subfolders": True}
SUB = BASE + "sub.txt/"
NAME = "Úvod #1?.MD"
PATH = BASE + quote(NAME)
BODY = "\ufeffPříručka 🐇".encode()
ETAG = '"v1"'
AUTH = "Basic " + b64encode(b"alice:synthetic").decode()


def response(path, number, counts=None):
    kind = extra = missing = ""
    size = len(BODY)
    if counts is not None:
        size = -1  # Nextcloud has not scanned the folder yet.
        kind = "<d:collection/>"
        extra = (
            f"<nc:contained-file-count>{counts[0]}</nc:contained-file-count>"
            f"<nc:contained-folder-count>{counts[1]}</nc:contained-folder-count>"
        )
    else:
        missing = (
            "<d:propstat><d:prop><nc:contained-file-count/><nc:contained-folder-count/>"
            "</d:prop><d:status>HTTP/1.1 404 Not Found</d:status></d:propstat>"
        )
    return (
        f"<d:response><d:href>{path}</d:href><d:propstat><d:prop>"
        f"<d:resourcetype>{kind}</d:resourcetype><oc:id>{number:08}demo</oc:id>"
        f"<oc:permissions>RG</oc:permissions><oc:size>{size}</oc:size>"
        f"<d:getetag>&quot;v1&quot;</d:getetag>{extra}</d:prop>"
        f"<d:status>HTTP/1.1 200 OK</d:status></d:propstat>{missing}</d:response>"
    )


ROOT = response(BASE, 1, (2, 1))
FILE = response(PATH, 2)
CHILDREN = FILE + response(BASE + "skip.pdf", 3) + response(BASE + "sub.txt/", 4, (1, 0))


def bad_path(listing):
    return dict(listing, entries=listing["entries"].replace(PATH, BASE + "bad%5Cname.md"))


@pytest.fixture
def dav(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_NEXTCLOUD", "synthetic")
    with _dav() as fixture:
        yield fixture


@contextmanager
def _dav():
    calls = []
    listing: dict = {"status": 207, "entries": ROOT + CHILDREN, "headers": {}}
    download: dict = {"status": 200, "body": BODY, "headers": {"ETag": ETAG}}

    views = {}
    settings = {
        "username": "alice",
        "app_password": {"env": "FYRR_TEST_NEXTCLOUD"},
    }

    class Handler(JsonHandler):
        def view(self):
            user = self.path.split("/")[4]
            path = self.path.replace(f"/files/{user}/", "/files/alice/")
            return user, views.get((user, path), views.get(user, (listing, download)))

        def do_PROPFIND(self):
            calls.append((self.path, self.headers.get("Depth"), self.headers.get("Authorization")))
            props = ET.fromstring(self.read_body()).find("{DAV:}prop")
            assert props is not None
            names = {child.tag for child in props}
            tree = "{http://nextcloud.org/ns}is-mount-root"
            if names - {tree} != {
                "{DAV:}resourcetype",
                "{DAV:}getetag",
                "{http://owncloud.org/ns}permissions",
                "{http://owncloud.org/ns}id",
                "{http://owncloud.org/ns}size",
                "{http://nextcloud.org/ns}contained-file-count",
                "{http://nextcloud.org/ns}contained-folder-count",
            }:
                return self.send_json(400, {})
            user, (page, _) = self.view()
            xml = (
                '<d:multistatus xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns" '
                'xmlns:nc="http://nextcloud.org/ns">' + page["entries"] + "</d:multistatus>"
            )
            if tree in names:
                for permission in ("RG", "RMG", "SG"):
                    field = f"<oc:permissions>{permission}</oc:permissions>"
                    mounted = "false" if permission == "RG" else "true"
                    xml = xml.replace(
                        field, f"<nc:is-mount-root>{mounted}</nc:is-mount-root>" + field
                    )
            xml = xml.replace("/files/alice/", f"/files/{user}/")
            self.send_json(
                page["status"],
                xml.encode(),
                {"Content-Type": "application/xml", **page["headers"]},
            )

        def do_POST(self):
            assert self.path == "/fake/replace"
            self.read_body()
            download["body"] = b"x" * len(BODY)
            self.send_json(200, {"result": True})

        def do_GET(self):
            calls.append(
                (self.path, self.headers.get("If-Match"), self.headers.get("Authorization"))
            )
            if self.path.endswith(("/first.txt", "/last.txt")):
                return self.send_json(200, BODY, {"ETag": ETAG})
            _, (_, file) = self.view()
            self.send_json(**file)

    with Serving(Handler) as server:
        settings["api_endpoint"] = server.endpoint

        def run(kind="content", documents=False):
            result = testkit.run_sync(
                "nextcloud",
                kind,
                settings=settings,
                scope={"folder": FOLDER, "include_documents": documents},
            )
            return result.documents[-1]["body"] if result.documents else None

        yield run, calls, listing, download, settings, views


def test_repeated_blank_confirmation(dav):
    _, _, listing, download, settings, _ = dav
    listing["entries"] = response(BASE, 1, (2, 0)) + FILE + response(BASE + "last.txt", 3)
    known = {}
    check_blank_retry(
        lambda **kw: scan("nextcloud", settings, {"folder": FOLDER}, known, **kw),
        known,
        lambda: download.update(status=200, body=b" " * len(BODY)),
        lambda: download.update(status=423),
        lambda: download.update(body=b"y" * len(BODY)),
    )


def test_direct_files_and_rename(dav):
    run, calls, listing, _, settings, _ = dav
    endpoint = settings["api_endpoint"]
    [change] = run()["changes"]
    assert calls == [(BASE, "1", AUTH), (PATH, ETAG, AUTH)]
    assert change["readers"] == ["grp:testkit"]
    assert change["root_id"] == "nextcloud:00000002demo"
    assert change["metadata"] == {
        "source_uri": endpoint + PATH,
        "source_type": "nextcloud-file",
        "project": FOLDER,
        "title": NAME,
        "labels": [],
    }
    assert change["sections"] == [{"text": NAME + "\n\nPříručka 🐇"}]
    name = " Q1\u00a0plan%20👩‍💻.txt"
    listing["entries"] = ROOT + CHILDREN.replace(PATH, BASE + quote(name)).replace(
        "skip.pdf", quote("Screenshot 10.00.00\u202fAM.png")
    )
    [renamed] = run()["changes"]
    assert renamed["root_id"] == change["root_id"]
    assert renamed["source_revision"] != change["source_revision"]
    assert renamed["metadata"]["title"] == name.strip()
    assert renamed["metadata"]["source_uri"] == endpoint + BASE + quote(name)
    assert calls[-1] == (BASE + quote(name), ETAG, AUTH)
    listing["entries"] = response(BASE, 1, (0, 0))
    empty = run("reconcile")
    assert empty["complete"] and not empty["root_ids"]


@pytest.mark.parametrize(
    "entries",
    [
        pytest.param("", id="empty"),
        pytest.param(CHILDREN, id="no-root"),
        pytest.param(ROOT, id="no-children"),
        pytest.param(ROOT + CHILDREN.replace(FILE, ""), id="partial"),
        pytest.param(
            ROOT.replace("<nc:contained-file-count>2</nc:contained-file-count>", "") + CHILDREN,
            id="no-count",
        ),
        pytest.param(ROOT + CHILDREN.replace("00000002demo", "00000003demo"), id="duplicate-id"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "skip.pdf"), id="duplicate-path"),
        pytest.param(
            ROOT + CHILDREN.replace(PATH, "https://other.invalid" + PATH), id="off-origin"
        ),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "sub/file.md"), id="nested"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "%2e%2e%2ffile.md"), id="traversal"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "%252fother.txt"), id="double-escape"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "a%5Cb.md"), id="backslash"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "a%0Ab.md"), id="control"),
        pytest.param(ROOT + CHILDREN.replace(PATH, BASE + "%ff.md"), id="utf8"),
        pytest.param(ROOT + CHILDREN.replace(PATH, PATH + "?download=1"), id="query"),
        pytest.param(
            ROOT + CHILDREN.replace("<oc:permissions>RG", "<oc:permissions>R"), id="unreadable"
        ),
        pytest.param(ROOT + CHILDREN.replace("200 OK", "403 Forbidden"), id="forbidden"),
        pytest.param(
            ROOT + CHILDREN.replace("404 Not Found", "500 Server Error"), id="failed-property"
        ),
        pytest.param(
            ROOT + CHILDREN.replace("<d:prop>", "<d:prop><oc:id>00000009demo</oc:id>", 1),
            id="duplicate-property",
        ),
        pytest.param(ROOT + CHILDREN.replace("&quot;v1&quot;", "*"), id="wildcard"),
        pytest.param(ROOT + CHILDREN.replace("<oc:size>", "<oc:size>-"), id="negative-size"),
        pytest.param(ROOT + CHILDREN.replace("<d:collection/>", "<d:other/>"), id="type"),
        pytest.param(ROOT + CHILDREN + "<d:error/>", id="error"),
    ],
)
def test_bad_listing_never_downloads(dav, entries):
    run, calls, listing, _, _, _ = dav
    listing["entries"] = entries
    with pytest.raises(ValueError, match=r"^nextcloud_"):
        run("reconcile")
    assert calls == [(BASE, "1", AUTH)]


@pytest.mark.parametrize(
    "status,headers",
    [
        (200, {}),
        (307, {"Location": "/other"}),
        (207, {"Content-Range": "bytes 0-5/20"}),
        (207, {"Link": '</more>; rel="next"'}),
    ],
)
def test_partial_or_wrong_status(dav, status, headers):
    run, calls, listing, _, _, _ = dav
    listing.update(status=status, headers=headers)
    with pytest.raises(
        ValueError, match=r"^(nextcloud_listing_invalid|nextcloud_partial_response|http_failure)$"
    ):
        run("reconcile")
    assert len(calls) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"body": BODY[:-1]},
        {"headers": {"ETag": '"v2"'}},
        {"headers": {"ETag": ETAG, "Content-Range": "bytes 0-5/20"}},
        {"headers": {"ETag": ETAG, "Content-Encoding": "unknown"}},
        {"status": 302, "headers": {"Location": "/other", "ETag": ETAG}},
        {"status": 412},
        {"status": 206},
    ],
)
def test_failed_download(dav, change):
    run, calls, _, download, *_ = dav
    download.update(change)
    with pytest.raises(
        ValueError, match=r"^(nextcloud_file_changed|nextcloud_partial_response|http_failure)$"
    ):
        run("reconcile")
    assert len(calls) == 2


def test_quarantine_keeps_identity(dav):
    _, calls, listing, download, settings, _ = dav
    download["body"] = b"\xff" * len(BODY)
    invalid = only_quarantined("nextcloud", settings, {"folder": FOLDER})
    calls.clear()
    listing["entries"] = listing["entries"].replace(
        f"<oc:size>{len(BODY)}", f"<oc:size>{testkit.DEFAULT_LIMITS.document_max_bytes + 1}"
    )
    large = only_quarantined("nextcloud", settings, {"folder": FOLDER})
    assert large["root_id"] == invalid["root_id"]
    assert large["sections"] == invalid["sections"] == [{"text": "\0"}]
    assert calls == [(BASE, "1", AUTH)]


def test_explicit_folder_and_user(monkeypatch):
    info = testkit.check_provider("nextcloud")
    valid = dict(
        username="alice",
        api_endpoint="https://example.org",
        app_password={"env": "FYRR_TEST_NEXTCLOUD"},
    )
    for scope in ({}, {"include_subfolders": False}):
        with pytest.raises(ConfigError, match="folder"):
            Scope.parse(scope)
        with pytest.raises(AssertionError, match=r"scope.*required"):
            testkit.check_config(info, valid, scope)
    for scope in ({"folder": FOLDER}, TREE, {"include_subfolders": True}):
        Scope.parse(scope)
        testkit.check_config(info, valid, scope)
    for folder in ("", "/", " ", ".", "docs/", "a//b", "docs/../other", "%2e%2e", "a\\b"):
        with pytest.raises(ConfigError, match="folder"):
            Scope.parse({"folder": folder})
    for username in ("", "..", "a:b", "a/b", "%2f", "a\n"):
        with pytest.raises(ConfigError, match="username"):
            Settings.parse(
                {
                    "username": username,
                    "api_endpoint": "https://example.org",
                    "app_password": {"env": "FYRR_TEST_NEXTCLOUD"},
                }
            )

    monkeypatch.setenv("FYRR_TEST_NEXTCLOUD", "synthetic")
    settings = {"username": "alice", "app_password": {"env": "FYRR_TEST_NEXTCLOUD"}}
    for origin in (
        "https://user@host",
        "https://host/path",
        "https://host\n",
        "https://host?x",
        "http://[::1]other",
        "https://host%2fother",
    ):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse(dict(settings, api_endpoint=origin))


@pytest.mark.parametrize("name", ["bad%00.md", "%ff.md", "%2e%2e%2ffile.md"])
def test_mixed_files(dav, name):
    run, calls, listing, download, settings, _ = dav
    first, last = BASE + "first.txt", BASE + "last.txt"
    listing["entries"] = (
        response(BASE, 1, (4, 0))
        + response(first, 5)
        + response(BASE + name, 6)
        + FILE
        + response(last, 7)
    )
    download["status"] = 404
    check_quarantine(
        "nextcloud",
        settings,
        {"folder": FOLDER},
        calls,
        [BASE, first, PATH, last],
        lambda: download.update(status=200),
        lambda: download.update(status=404),
    )
    download["status"] = 403
    assert run()["changes"][2]["sections"] == [{"text": "\0"}]
    download["status"] = 401
    with pytest.raises(ValueError, match="http_failure"):
        run()


def test_subtitles(dav):
    run, _, listing, download, _, _ = dav
    entry = response(BASE + "talk.vtt", 2).replace(f"<oc:size>{len(BODY)}", f"<oc:size>{len(TALK)}")
    listing["entries"] = response(BASE, 1, (1, 0)) + entry
    download["body"] = TALK
    [change] = run()["changes"]
    assert change["sections"] == talk_sections("talk.vtt")


def test_html_file(dav):
    run, _, listing, download, _, _ = dav
    data = " \ufeff \n<h4>Tým</h4>Čtení<style>noise</style>".encode()
    listing["entries"] = response(BASE, 1, (1, 0)) + response(BASE + "manual.HTM", 2).replace(
        f"<oc:size>{len(BODY)}", f"<oc:size>{len(data)}"
    )
    download["body"] = data
    [row] = run()["changes"]
    assert row["readers"] == ["grp:testkit"]
    assert row["sections"] == [
        {
            "text": "manual.HTM\n\nTým\n\nČtení",
            "location": {"kind": "heading", "label": "Tým", "index": 0},
        }
    ]


def test_documents(dav, monkeypatch):
    run, calls, listing, download, settings, _ = dav
    for suffix, data, expected in (
        ("PDF", pdf(), "[Page 1]\nDocument number 42"),
        ("xlsx", b"invalid", "\0"),
        ("pptx", b"invalid", "\0"),
        ("docx", word(""), None),
        ("docx", word("Čtení 東京"), "Čtení 東京"),
    ):
        name = "test." + suffix
        entry = response(BASE + name, 2).replace(f"<oc:size>{len(BODY)}", f"<oc:size>{len(data)}")
        listing["entries"] = response(BASE, 1, (1, 0)) + entry
        download["body"] = data
        calls.clear()
        assert run() is None
        assert calls == [(BASE, "1", AUTH)]
        if expected == "\0":
            only_quarantined(
                "nextcloud", settings, dict({"folder": FOLDER}, include_documents=True)
            )
            continue
        result = run(documents=True)
        if expected is None:
            assert result is None
        else:
            [change] = result["changes"]
            text = name + "\n\n" + expected
            section = {"text": text}
            if suffix == "PDF":
                section["location"] = PAGE_ONE
            assert change["sections"] == [section]
    # A profile proves the indexed bytes without running the document worker again.
    monkeypatch.setenv("FYRR_TEST_BOB", "reader")
    settings["profiles"] = [
        {"user_id": "bob", "username": "bob", "app_password": {"env": "FYRR_TEST_BOB"}}
    ]
    source = dict(
        source_id="docs",
        provider="nextcloud",
        permissions="sync",
        settings=settings,
        scope={"folder": FOLDER, "include_documents": True},
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
    monkeypatch.setattr(sys, "executable", "/bin/false")
    with pytest.raises(RuntimeError, match="document_worker_failed"):
        run(documents=True)
    pages = iter([[(row["root_id"], row["source_revision"])]])
    scan = runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))
    assert next(scan.permissions(None)).documents[0].readers == ("usr:profile:docs:bob",)


@pytest.mark.parametrize("suffix", ["pdf", "docx", "html"])
def test_full_read_of_published_document_near_limit(dav, monkeypatch, suffix, subtests):
    _, calls, listing, download, settings, _ = dav
    # The published text and filename fit in 64 KiB, but repeated labels do not.
    if suffix == "html":
        data = b"<h2>Chapter</h2>" + b"x" * 65_503
    else:
        data = pdf("x" * 65_510) if suffix == "pdf" else word("", ("Chapter", "x" * 65_501))
    data += b"\n"
    entry = response(BASE + "manual." + suffix, 2)
    listing["entries"] = response(BASE, 1, (1, 0)) + entry.replace(
        f"<oc:size>{len(BODY)}", f"<oc:size>{len(data)}"
    )
    download["body"] = data
    monkeypatch.setenv("FYRR_TEST_BOB", "reader")
    settings["profiles"] = [
        {"user_id": "bob", "username": "bob", "app_password": {"env": "FYRR_TEST_BOB"}}
    ]
    source = dict(
        source_id="docs",
        provider="nextcloud",
        permissions="sync",
        settings=settings,
        scope={"folder": FOLDER, "include_documents": True},
        limits={**asdict(testkit.DEFAULT_LIMITS), "document_max_bytes": 65_536},
        full=True,
    )
    old = runtime.open_connector(source)
    [doc] = old.documents()
    revision = doc.revision(data, (), old.context.limits)

    def indexed(*cursors, full=True):
        pages = iter([[(doc.root_id, revision)]])
        return runtime.open_connector(
            dict(source, related_cursors=cursors, full=full),
            revision_view=(None, lambda: next(pages, [])),
        )

    def reconcile(connector):
        calls.clear()
        [page] = connector.listing(None)
        assert page.complete and list(page.root_ids) == [doc.root_id]
        assert [tag for _, tag, _ in calls] == ["1", ETAG, "1"]

    for full in (False, True):
        with subtests.test(full=full):
            reconcile(indexed(full=full))
    # A listing can keep an ID without accepting the file for publication.
    reconcile(runtime.open_connector(source))
    [new] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
    assert new["source_revision"].startswith("invalid:")

    calls.clear()
    assert not list(indexed().content(None))
    assert [tag for _, tag, _ in calls] == ["1", ETAG]
    retry = "pending:" + revision.partition(":")[2]
    for cursor in (retry, "verify-all-files"):
        [grant] = next(indexed(cursor).permissions(None)).documents
        assert grant.readers == ("usr:profile:docs:bob",)
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:")
    # Same size and ETag, different bytes. The replacement needs the new layout.
    download["body"] = data[:-1] + b" "
    [row] = next(indexed().content(None)).changes.to_pylist()
    assert row["source_revision"].startswith("invalid:")
    assert not next(indexed(retry).permissions(None)).documents[0].readers
    reconcile(indexed())
    download["body"] = b"\xff" * len(data)
    with pytest.raises(ValueError, match="no_readable_items"):
        list(indexed().listing(None))


def test_shared_file_at_reader_path(dav, monkeypatch):
    _, calls, listing, download, settings, views = dav
    profiles = []
    for user in ("bob", "eve"):
        env = "FYRR_TEST_" + user.upper()
        monkeypatch.setenv(env, user + "-secret")
        profiles.append(dict(user_id=user, username=user, app_password={"env": env}))
    settings["profiles"] = profiles
    source = dict(
        source_id="docs",
        provider="nextcloud",
        permissions="sync",
        settings=settings,
        scope={"folder": FOLDER},
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    states = {
        "old": (listing, download),
        "new": (
            dict(listing, entries=listing["entries"].replace("v1", "v2")),
            dict(download, headers={"ETag": '"v2"'}),
        ),
        "denied": (dict(listing, status=404), download),
        "renamed": (
            dict(listing, entries=listing["entries"].replace(PATH, BASE + "new.txt")),
            download,
        ),
        "redacted": (listing, dict(download, body=b"x" * len(BODY))),
        "different": (
            dict(listing, entries=listing["entries"].replace("00000002", "00000009")),
            download,
        ),
    }
    revisions = {}
    for version in ("old", "new"):
        views["alice"] = states[version]
        [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[version] = row["source_revision"]
    assert revisions["old"] != revisions["new"]

    def scan(indexed):
        pages = iter([[("nextcloud:00000002demo", revisions[indexed])]])
        return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

    views.update(alice=states["old"], bob=states["old"], eve=states["old"])
    calls.clear()
    assert not list(scan("old").content(None))
    assert calls == [(BASE, "1", AUTH)]
    calls.clear()
    [grant] = next(scan("old").permissions(None)).documents
    assert len(grant.readers) == 2
    assert [tag for _, tag, _ in calls] == ["1", "1", ETAG, "1", ETAG] * 2
    # A renamed file still has its indexed ID. Neither profile can prove the old name.
    views["alice"] = (bad_path(listing), download)
    calls.clear()
    [grant] = next(scan("old").permissions(None)).documents
    assert grant.root_id == row["root_id"] and not grant.readers
    assert all(tag == "1" for _, tag, _ in calls)
    # Force a fresh read even if the server reused both ETag and size.
    views["alice"] = states["redacted"]
    source["full"] = True
    [row] = next(scan("old").content(None)).changes.to_pylist()
    assert row["source_revision"] != revisions["old"]
    del source["full"]
    # A leading space changes only the URI, as the published title is stripped.
    moved = dict(listing, entries=listing["entries"].replace(PATH, BASE + "%20" + quote(NAME)))
    for view in (states["new"], states["renamed"], (moved, download)):
        views["alice"] = view
        calls.clear()
        [row] = next(scan("old").content(None)).changes.to_pylist()
        assert row["source_revision"] != revisions["old"]
        assert len(calls) == 2 and calls[1][0] == row["source_uri"].removeprefix(
            settings["api_endpoint"]
        )
    views["alice"] = states["old"]
    views["bob"] = (listing, dict(download, status=403))
    assert next(scan("old").permissions(None)).documents[0].readers == ("usr:profile:docs:eve",)

    # A bad path in Bob's folder must not prevent revoking Eve's share.
    views["bob"] = (bad_path(listing), download)
    [grant] = next(scan("old").permissions(None)).documents
    assert grant.readers == ("usr:profile:docs:eve",)
    views["eve"] = states["denied"]
    [grant] = next(scan("old").permissions(None)).documents
    assert not grant.readers

    views["eve"] = states["old"]
    views["bob"] = states["different"]
    calls.clear()
    [grant] = next(scan("old").permissions(None)).documents
    assert grant.readers == ("usr:profile:docs:eve",)
    assert [tag for _, tag, _ in calls] == ["1", "1", "1", ETAG] * 2
    for change in ({"body": BODY[:-1]}, {"status": 409}, {"status": 412}, {"status": 423}):
        views["bob"] = (listing, dict(download, **change))
        with pytest.raises(ValueError, match="nextcloud_file_changed"):
            next(scan("old").permissions(None))
    missing_size = listing["entries"].replace(f"<oc:size>{len(BODY)}</oc:size>", "")
    views["bob"] = (dict(listing, entries=missing_size), download)
    with pytest.raises(ValueError, match="nextcloud_properties_invalid"):
        next(scan("old").permissions(None))

    # After unsharing, a large personal folder can occupy the same path.
    for entries in ("<d:response/>" * 200_001, " " * _http.MAX_RESPONSE + listing["entries"]):
        huge = (dict(listing, entries=entries), download)
        views.update(alice=states["old"], bob=huge, eve=states["old"])
        [grant] = next(scan("old").permissions(None)).documents
        assert grant.readers == ("usr:profile:docs:eve",)
        views["eve"] = states["denied"]
        assert not next(scan("old").permissions(None)).documents[0].readers
        views["alice"] = huge
        with pytest.raises(ValueError, match="nextcloud_xml_limit"):
            next(scan("old").permissions(None))

    for indexed, primary, bob, eve in product(revisions, revisions, states, states):
        views.update(alice=states[primary], bob=states[bob], eve=states[eve])
        [grant] = next(scan(indexed).permissions(None)).documents
        expected = tuple(
            f"usr:profile:docs:{user}"
            for user, state in (("bob", bob), ("eve", eve))
            if state == primary == indexed
        )
        assert grant.readers == expected
        proof = f"fyrr:proof:v1:{revisions[indexed]}:"
        assert grant.permission_revision.startswith(proof) == bool(expected)
    for path, _, auth in calls:
        user = path.split("/")[4]
        password = "synthetic" if user == "alice" else user + "-secret"
        assert auth == "Basic " + b64encode(f"{user}:{password}".encode()).decode()
    views.update(bob=states["new"], eve=states["denied"])
    assert [user.id for user in next(scan("new").members(None)).users] == ["profile:docs:bob"]
    for entries in (
        ROOT + FILE,
        listing["entries"].replace("00000002demo", "00000003demo"),
        listing["entries"].replace("404 Not Found", "500 Server Error"),
    ):
        views["eve"] = (dict(listing, entries=entries), download)
        with pytest.raises(ValueError, match="nextcloud_listing_incomplete"):
            next(scan("new").permissions(None))
    views["alice"] = (dict(listing, entries=ROOT + FILE), download)
    with pytest.raises(ValueError, match="nextcloud_listing_incomplete"):
        next(scan("new").permissions(None))
    calls.clear()
    monkeypatch.setenv("FYRR_TEST_BOB", "synthetic")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan("new").permissions(None))
    profiles[0]["app_password"] = settings["app_password"]
    with pytest.raises(ConfigError, match="dedicated credentials"):
        scan("new")
    profiles[0]["username"] = "Alice"
    with pytest.raises(ConfigError, match="duplicate Nextcloud account"):
        scan("new")
    profiles[0]["user_id"] = "eve"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan("new")
    assert not calls


def test_tree_moves_and_incomplete_listings(dav):
    _, calls, listing, download, settings, views = dav
    known = {}

    def sync(scope=TREE):
        batches = scan("nextcloud", settings, scope, known).content(None)
        return [row for batch in batches for row in batch.changes.to_pylist()]

    def move_folder(folder):
        child = folder + quote("Čísla 1") + "/"
        listing["entries"] = response(BASE, 1, (1, 1)) + FILE + response(folder, 4, (0, 1))
        branch = response(child, 5, (1, 0))
        views["alice", folder] = (
            dict(listing, entries=response(folder, 4, (0, 1)) + branch),
            download,
        )
        page = dict(listing, entries=branch + response(child + "old.md", 6))
        views["alice", child] = (page, download)
        return child, page

    child, _ = move_folder(SUB)
    direct, nested = sync()
    assert nested["source_uri"].endswith(child + "old.md")
    for row in (direct, nested):
        known[row["root_id"]] = row["source_revision"]
    calls.clear()
    assert not sync()
    assert [path for path, _, _ in calls] == [BASE, SUB, child]
    child, page = move_folder(BASE + "new/")
    [renamed] = sync()
    assert renamed["root_id"] == nested["root_id"]
    assert renamed["source_uri"].endswith(child + "old.md")
    known[renamed["root_id"]] = renamed["source_revision"]
    page["entries"] = response(child, 5, (1, 0)) + response(child + "ignore.bin", 7)
    listing["entries"] = (
        response(BASE, 1, (2, 1))
        + FILE
        + response(BASE + "new.txt", 6)
        + response(BASE + "new/", 4, (0, 1))
    )
    [moved] = sync()
    assert moved["root_id"] == nested["root_id"] and moved["title"] == "new.txt"
    assert moved["source_uri"].endswith(BASE + "new.txt")
    known[moved["root_id"]] = moved["source_revision"]

    # The moved file is gone, but a later incomplete folder must prevent its deletion.
    listing["entries"] = response(BASE, 1, (1, 1)) + FILE + response(BASE + "new/", 4, (0, 1))
    page["entries"] = response(child, 5, (1, 0))
    for status, code in (
        (403, "http_failure"),
        (404, "http_failure"),
        (207, "nextcloud_listing_incomplete"),
    ):
        page["status"] = status
        for kind in ("content", "listing"):
            with pytest.raises(ValueError, match=code):
                next(getattr(scan("nextcloud", settings, TREE, known), kind)(None))
    page["entries"] += response(child + "ignore.bin", 7)
    [gone] = sync()
    assert gone["op"] == "delete" and gone["root_id"] == moved["root_id"]

    known.clear()
    root = "/remote.php/dav/files/alice/"
    listing["entries"] = response(root, 1, (1, 0)) + response(root + "top.md", 8)
    [top] = sync({"include_subfolders": True})
    assert top["source_uri"] == settings["api_endpoint"] + root + "top.md"


def test_tree_bounds_and_mounts(dav, monkeypatch):
    _, calls, listing, download, settings, views = dav
    branch = response(SUB, 4, (0, 1))
    listing["entries"] = response(BASE, 1, (1, 1)) + FILE + branch
    mount = response(SUB + "external/", 5, (1, 0)).replace(
        "<oc:permissions>RG", "<oc:permissions>RMG"
    )
    page = dict(listing, entries=branch + mount)
    views["alice", SUB] = (page, download)

    def sync():
        calls.clear()
        return list(scan("nextcloud", settings, TREE, {}).content(None))

    for module, limit, allowed, code in (
        (connector, "MAX_DEPTH", 1, "nextcloud_tree_limit"),
        (connector, "MAX_ENTRIES", 3, "nextcloud_tree_limit"),
        (_http, "MAX_PAGES", 3, "request_limit"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(module, limit, allowed)
            sync()
            assert [path for path, _, _ in calls] == [BASE, PATH, SUB]
            patch.setattr(module, limit, allowed - 1)
            with pytest.raises(ValueError, match=code):
                sync()

    page["entries"] = response(SUB, 4, (1, 0)) + response(SUB + "bad%5Cname.md", 5)
    listing["entries"] = response(BASE, 1, (1, 1)) + FILE + response(SUB, 4, (1, 0))
    [batch] = sync()
    good, blocked = batch.changes.to_pylist()
    assert blocked["source_revision"].startswith("invalid:")
    assert not good["source_revision"].startswith("invalid:")
    assert [path for path, _, _ in calls] == [BASE, PATH, SUB]

    listing["entries"] = response(BASE, 1, (1, 1)) + FILE + branch
    for bad in (
        branch + response(SUB + "loop/", 1, (0, 0)),
        branch + response(SUB + "%2e%2e/", 5, (0, 0)),
        branch + response(BASE + "outside/", 5, (0, 0)),
        response(SUB, 7, (0, 0)),
    ):
        page["entries"] = bad
        with pytest.raises(ValueError, match="nextcloud_"):
            sync()
        assert [path for path, _, _ in calls] == [BASE, PATH, SUB]

    # The counts in the parent predate an upload or removal in the child.
    for entries in (
        response(SUB, 4, (0, 0)),
        response(SUB, 4, (1, 1)) + mount + response(SUB + "upload.bin", 6),
    ):
        page["entries"] = entries
        [batch] = sync()
        assert batch.changes.num_rows == 1


def test_tree_readers(dav, monkeypatch):
    _, calls, listing, download, settings, views = dav
    monkeypatch.setenv("FYRR_TEST_BOB", "reader")
    settings["profiles"] = [
        {"user_id": "bob", "username": "bob", "app_password": {"env": "FYRR_TEST_BOB"}}
    ]
    sibling = BASE + "public/"
    listing["entries"] = (
        response(BASE, 1, (1, 2)) + FILE + response(SUB, 4, (1, 0)) + response(sibling, 5, (1, 0))
    )
    for path, number in ((SUB, 4), (sibling, 5)):
        page = dict(
            listing, entries=response(path, number, (1, 0)) + response(path + "a.md", number + 2)
        )
        views["alice", path] = views["bob", path] = (page, download)
    known = {}

    def source():
        return scan("nextcloud", settings, TREE, known, readers=())

    for batch in source().content(None):
        for row in batch.changes.to_pylist():
            known[row["root_id"]] = row["source_revision"]
    direct, private, public = known

    def grants():
        return {doc.root_id: doc.readers for doc in next(source().permissions(None)).documents}

    reader = ("usr:profile:docs:bob",)
    assert grants() == dict.fromkeys(known, reader)
    allowed = {direct: reader, private: (), public: reader}
    page, _ = views["alice", SUB]
    monkeypatch.setenv("FYRR_TEST_EVE", "other")
    settings["profiles"].append(
        {"user_id": "eve", "username": "eve", "app_password": {"env": "FYRR_TEST_EVE"}}
    )
    for path in (SUB, sibling):
        views["eve", path] = views["alice", path]
    assert grants() == dict.fromkeys(known, (*reader, "usr:profile:docs:eve"))
    views["eve"] = (dict(listing, status=404), download)

    # A denied property belongs to one child of the multistatus response.
    for entry, prop, value, excluded in (
        (FILE, "d:getetag", "&quot;v1&quot;", direct),
        (response(SUB, 4, (1, 0)), "nc:contained-file-count", "1", private),
        (FILE, "d:resourcetype", "", direct),
        (response(SUB, 4, (1, 0)), "d:resourcetype", "<d:collection/>", private),
    ):
        denied = entry.replace(f"<{prop}>{value}</{prop}>", "").replace(
            "</d:response>",
            f"<d:propstat><d:prop><{prop}/></d:prop>"
            "<d:status>HTTP/1.1 403 Forbidden</d:status></d:propstat></d:response>",
        )
        entries = listing["entries"].replace(entry, denied)
        partial = (dict(listing, entries=entries), download)
        views["bob"] = partial
        assert grants() == dict.fromkeys(known, reader) | {excluded: ()}
        assert [user.id for user in next(source().members(None)).users] == ["profile:docs:bob"]
        if prop == "d:resourcetype":
            # A denied child cannot excuse a missing entry or too many of a known type.
            for counts in ((1, 3), (2, 1) if excluded == direct else (0, 3)):
                bad = entries.replace(response(BASE, 1, (1, 2)), response(BASE, 1, counts))
                views["bob"] = (dict(listing, entries=bad), download)
                with pytest.raises(ValueError, match="nextcloud_listing_incomplete"):
                    grants()
        views["alice"] = partial
        with pytest.raises(ValueError, match="nextcloud_propstat_failed"):
            grants()
        del views["alice"]

    # Nextcloud presents an incoming share as a mount at the reader's path.
    shared = response(SUB, 4, (1, 0)).replace(">RG<", ">SG<")
    personal = (
        response(BASE, 1, (1, 3))
        + FILE
        + shared
        + response(sibling, 5, (1, 0))
        + response(BASE + quote("100%25 unrelated") + "/", 8, (1, 0))
    )
    views["bob"] = (dict(listing, entries=personal), download)
    views["bob", SUB] = (dict(page, entries=shared + response(SUB + "a.md", 6)), download)
    assert grants() == dict.fromkeys(known, reader)
    assert not any("unrelated" in path for path, _, _ in calls)
    views["bob"] = (dict(listing, entries=personal.replace("00000004", "00000009")), download)
    calls.clear()
    assert grants() == allowed
    assert all(path != SUB.replace("alice", "bob") for path, _, _ in calls)
    del views["bob"]
    for status in (403, 404):
        views["bob", SUB] = (dict(page, status=status), download)
        calls.clear()
        assert grants() == allowed
        assert all(path != SUB.replace("alice", "bob") + "a.md" for path, _, _ in calls)
        views["bob", SUB] = (page, download)
        views["bob", SUB + "a.md"] = (page, dict(download, status=status))
        assert grants() == allowed
    views["bob", SUB] = (dict(page, entries=response(SUB, 4, (1, 0))), download)
    with pytest.raises(ValueError, match="nextcloud_listing_incomplete"):
        grants()

    # Eve sees the shared tree and a second incoming share of one of its entries.
    views["bob"] = (dict(listing, status=404), download)
    team = response(SUB, 4, (1, 1))
    listing["entries"] = listing["entries"].replace(response(SUB, 4, (1, 0)), team)
    inner = response(SUB + "inner/", 9, (0, 0))
    for user in ("alice", "eve"):
        root = team if user == "alice" else team.replace(">RG<", ">SG<")
        entries = root + inner + response(SUB + "a.md", 6)
        views[user, SUB] = (dict(page, entries=entries), download)
        views[user, SUB + "inner/"] = (dict(page, entries=inner), download)
    for counts, extra in (
        ((1, 3), response(BASE + "alias/", 9, (0, 0))),
        ((2, 2), response(BASE + "alias.md", 6)),
    ):
        entries = (
            response(BASE, 1, counts)
            + extra.replace(">RG<", ">SG<")
            + FILE.replace(">RG<", ">SG<")
            + team.replace(">RG<", ">SG<")
            + response(sibling, 5, (1, 0))
        )
        views["eve"] = (dict(listing, entries=entries), download)
        calls.clear()
        assert grants() == dict.fromkeys(known, ("usr:profile:docs:eve",))
        assert [user.id for user in next(source().members(None)).users] == ["profile:docs:eve"]
        assert not any("alias" in path for path, _, _ in calls)


def test_resume_past_request_limit(dav, monkeypatch):
    *_, settings, _ = dav
    count = _http.MAX_PAGES + 1
    listing = (
        '<d:multistatus xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns" '
        'xmlns:nc="http://nextcloud.org/ns">'
        + response(BASE, 1, (count, 0))
        + "".join(response(BASE + f"{n}.txt", n + 2) for n in range(count))
        + "</d:multistatus>"
    ).encode()
    reads = []

    def answer(request):
        if request.method == "PROPFIND":
            return 207, listing, {}
        reads.append(request.url)
        return 200, BODY, {"ETag": ETAG}

    session = _http.session()
    session.mount(settings["api_endpoint"], WorldAdapter(answer))
    monkeypatch.setattr(_http, "session", lambda headers: session)
    source = dict(
        source_id="docs",
        provider="nextcloud",
        settings=settings,
        scope={"folder": FOLDER},
        permissions="fixed",
        readers=["grp:testkit"],
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    known = {}
    cursor = None

    def sync():
        nonlocal cursor
        pages = iter([list(known.items())])
        scan = runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))
        for batch in scan.content(cursor):
            cursor = batch.cursor
            known.update(
                (row["root_id"], row["source_revision"]) for row in batch.changes.to_pylist()
            )

    with pytest.raises(ValueError, match="request_limit"):
        sync()
    assert len(known) == len(reads) == _http.MAX_PAGES - 1
    sync()
    assert len(known) == len(set(reads)) == len(reads) == count


if __name__ == "__main__":
    # A bad personal path and an independent share removal for scripts/diff-vs-main.
    import json

    with _dav() as (_, _, listing, download, settings, views):
        views["bob"] = (bad_path(listing), download)
        views["eve"] = (dict(listing, status=404), download)
        print(json.dumps({"endpoint": settings["api_endpoint"]}), flush=True)
        sys.stdin.read()
