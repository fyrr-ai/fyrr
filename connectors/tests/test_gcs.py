"""Google Cloud Storage JSON API through the installed provider."""

import hashlib
import json
import sys
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import PAGE_ONE, pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from file_scans import (
    TALK,
    check_blank_retry,
    check_content,
    check_quarantine,
    only_quarantined,
    scan,
    talk_sections,
)

from fyrr_connectors import _http, _snapshot, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.gcs.config import Scope, Settings

LIST = "/storage/v1/b/example/o"
NAME = "docs/sub/Úvod #1?.MD"
DOWNLOAD = f"/download{LIST}/docs%2Fsub%2F%C3%9Avod%20%231%3F.MD"
BODY = "Příliš 🦊".encode()
SCOPE = {"bucket": "example", "prefix": "docs/"}


@pytest.fixture
def gcs(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_GCS", "synthetic")
    calls = []
    item = {"bucket": "example", "name": NAME, "generation": "123", "size": str(len(BODY))}
    first = {"kind": "storage#objects", "nextPageToken": "+/="}
    page: dict = {
        "kind": "storage#objects",
        "items": [{"bucket": "example", "name": "docs/a.pdf"}, item],
    }
    media: dict = {"status": 200, "data": BODY, "headers": {"X-Goog-Generation": "123"}}

    class Handler(JsonHandler):
        def do_GET(self):
            if self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(401, {})
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            calls.append((url.path, query))
            if url.path == LIST:
                return self.send_json(200, page if "pageToken" in query else first, page_headers)
            if url.path.endswith(("docs%2Fa.txt", "docs%2Fzz.txt")):
                return self.send_json(200, BODY)
            if url.path.startswith(f"/download{LIST}/"):
                return self.send_json(media["status"], media["data"], media["headers"])
            self.send_json(404, {})

    page_headers: dict[str, str] = {}
    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_TEST_GCS"}}

        def run(kind="content", prefix="docs/", *, documents=False):
            return testkit.run_sync(
                "gcs",
                kind,
                settings=settings,
                scope={**SCOPE, "prefix": prefix, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, item, page, media, calls, page_headers, settings


def test_generation_and_subpaths(gcs):
    run, item, page, media, calls, _, _ = gcs
    [change] = run()["changes"]
    assert calls == [
        (LIST, {"prefix": ["docs/"]}),
        (LIST, {"prefix": ["docs/"], "pageToken": ["+/="]}),
        (DOWNLOAD, {"alt": ["media"], "generation": ["123"]}),
    ]
    uri = "gs://example/docs/sub/%C3%9Avod%20%231%3F.MD"
    assert change["root_id"] == "gcs:" + hashlib.sha256(uri.encode()).hexdigest()
    assert change["readers"] == ["grp:testkit"]
    assert change["metadata"] == {
        "source_uri": uri,
        "source_type": "gcs-object",
        "project": "example",
        "title": NAME,
        "labels": [],
    }
    assert change["sections"] == [{"text": NAME + "\n\nPříliš 🦊"}]
    media["headers"]["Content-Range"] = f"bytes 0-{len(BODY) - 1}/{len(BODY)}"
    assert run()["changes"] == [change]
    item.update(generation="456")
    media["headers"]["X-Goog-Generation"] = "456"
    [updated] = run(prefix="docs")["changes"]
    assert calls[-2][1]["prefix"] == ["docs"]
    assert updated["root_id"] == change["root_id"]
    assert updated["source_revision"] != change["source_revision"]
    assert calls[-1][1]["generation"] == ["456"]
    item["size"] = "0"
    media.update(data=b"", headers={})
    assert run("reconcile")["root_ids"] == []
    page.pop("items")
    listing = run("reconcile")
    assert listing["complete"] and listing["root_ids"] == []


@pytest.mark.parametrize(
    ("target", "patch", "error"),
    [
        ("page", {"kind": "storage#buckets"}, "page"),
        ("page", {"error": {}}, "page"),
        ("page", {"items": None}, "page"),
        ("page", {"prefixes": ["docs/sub/"]}, "page"),
        ("headers", {"Content-Range": "bytes 0-20/90"}, "page"),
        ("headers", {"Link": "</other>; rel=next"}, "page"),
        ("page", {"nextPageToken": "+/="}, "token"),
        ("page", {"nextPageToken": None}, "token"),
        ("page", {"nextPageToken": ""}, "token"),
        ("item", {"bucket": "another"}, "object"),
        ("item", {"timeDeleted": "2026-01-01T10:00:00Z"}, "object"),
        ("item", {"name": "docs2/file.txt"}, "object"),
        ("item", {"name": "docs/sub/../secret.txt"}, "object"),
        ("item", {"name": "docs/sub%2Fsecret.txt"}, "object"),
        ("item", {"name": "docs/a.pdf"}, "object"),
        ("item", {"generation": "0"}, "metadata"),
        ("item", {"generation": "12&alt=json"}, "metadata"),
        ("item", {"size": True}, "metadata"),
        ("item", {"size": "-1"}, "metadata"),
        ("media", {"data": BODY + b"x"}, "download"),
        ("media", {"data": BODY[:-1]}, "download"),
        ("media", {"headers": {"x-goog-generation": "124"}}, "download"),
        ("media", {"headers": {"Content-Range": "bytes 0-10/50"}}, "download"),
        ("media", {"status": 303, "headers": {"Location": "/other"}}, "http"),
    ],
)
def test_incomplete_scan(gcs, target, patch, error):
    run, item, page, media, calls, headers, _ = gcs
    {"page": page, "item": item, "media": media, "headers": headers}[target].update(patch)
    with pytest.raises(
        ValueError, match="^http_failure$" if error == "http" else f"^gcs_{error}_invalid$"
    ):
        run("reconcile")
    assert len(calls) == {"headers": 1, "media": 3}.get(target, 2)


def test_quarantine(gcs):
    _, item, _, media, calls, _, settings = gcs
    item.update(name="docs/z.txt", size="1")
    media["data"] = b"\xff"
    invalid = only_quarantined("gcs", settings, SCOPE)
    assert invalid["sections"] == [{"text": "\0"}]
    item["contentEncoding"] = "gzip"
    media["data"] = b"A"
    calls.clear()
    encoded = only_quarantined("gcs", settings, SCOPE)
    assert encoded["sections"] == [{"text": "\0"}]
    assert all(path == LIST for path, _ in calls)
    del item["contentEncoding"]
    item["size"] = str(testkit.DEFAULT_LIMITS.document_max_bytes + 1)
    calls.clear()
    large = only_quarantined("gcs", settings, SCOPE)
    assert large["root_id"] == invalid["root_id"] and large["sections"] == [{"text": "\0"}]
    assert all(path == LIST for path, _ in calls)


@pytest.mark.parametrize("name", ["docs/b\0.md", "docs/b%2fother.md", "docs/b\ud800.md"])
def test_mixed_files(gcs, name):
    run, item, page, media, calls, _, settings = gcs
    page["items"] = [
        dict(item, name="docs/a.txt"),
        dict(item, name=name),
        item,
        dict(item, name="docs/zz.txt"),
    ]
    media["headers"]["X-Goog-Generation"] = "124"
    expected = [
        LIST,
        LIST,
        f"/download{LIST}/docs%2Fa.txt",
        DOWNLOAD,
        f"/download{LIST}/docs%2Fzz.txt",
    ]
    check_quarantine(
        "gcs",
        settings,
        SCOPE,
        calls,
        expected,
        lambda: media.update(headers={}),
        lambda: media.update(headers={"X-Goog-Generation": "124"}),
    )
    media.update(status=403, data={})
    assert run()["changes"][2]["sections"] == [{"text": "\0"}]
    media["data"] = {"error": {"errors": [{"reason": "forbidden"}]}}
    assert run()["changes"][2]["sections"] == [{"text": "\0"}]
    for reasons in (["rateLimitExceeded"], ["accountDisabled"], ["forbidden", "accountDisabled"]):
        media["data"] = {"error": {"errors": [{"reason": reason} for reason in reasons]}}
        with pytest.raises(ValueError, match="http_failure"):
            run()
    media["status"] = 401
    with pytest.raises(ValueError, match="http_failure"):
        run()


def test_optional_documents(gcs):
    run, item, page, media, calls, _, settings = gcs
    page["items"] = [item]
    for ext, data, text in (
        ("PDF", pdf(), "[Page 1]\nDocument number 42"),
        ("docx", word("文書"), "文書"),
    ):
        name = f"docs/file.{ext}"
        item.update(name=name, size=str(len(data)))
        media["data"] = data
        calls.clear()
        assert run("reconcile")["root_ids"] == []
        assert all(path == LIST for path, _ in calls)
        [change] = run(documents=True)["changes"]
        section = {"text": name + "\n\n" + text}
        if ext == "PDF":
            section["location"] = PAGE_ONE
        assert change["sections"] == [section]
        known = {change["root_id"]: change["source_revision"]}
        with patch("fyrr_connectors._files.subprocess.run") as worker:
            source = scan("gcs", settings, dict(SCOPE, include_documents=True), known)
            assert not list(source.content(None))
            worker.assert_not_called()
    for ext in ("xlsx", "PPTX", "docx"):
        item.update(name=f"docs/file.{ext}", size="3")
        media["data"] = b"bad"
        change = only_quarantined("gcs", settings, dict(SCOPE, include_documents=True))
        assert change["sections"] == [{"text": "\0"}]
    media["data"] = word("")
    item["size"] = str(len(media["data"]))
    assert run("reconcile", documents=True)["root_ids"] == []
    with patch("fyrr_connectors._files.subprocess.run") as worker:
        worker.return_value.returncode = 127
        with pytest.raises(RuntimeError, match="document_worker_failed"):
            run(documents=True)


def test_subtitles(gcs):
    run, item, page, media, calls, _, settings = gcs
    page["items"] = [item]
    srt = b"\xef\xbb\xbf1\r\n00:00:31,000 --> 00:00:33,000\r\nAhoj\r\n\r\n"
    srt += b"2\r\n00:01:02,000 --> 00:01:03,000\r\nDone\r\n"
    for name, data in (
        ("docs/talk.vtt", TALK),
        ("docs/talk.vtt", TALK.replace(b"33.000\n", b"33.000\f\n") + b"\0"),
        ("docs/talk.SRT", srt),
    ):
        item.update(name=name, size=str(len(data)))
        media["data"] = data
        [change] = run()["changes"]
        assert change["sections"] == talk_sections(name)
        known = {change["root_id"]: change["source_revision"]}
        assert not list(scan("gcs", settings, SCOPE, known).content(None))
    item["name"] = "docs/talk.vtt"
    for data in (b"", b"WEBVTT\n", b"WEBVTT\n\n00:01.000 --> 00:02.000\n<i></i>\n"):
        item["size"] = str(len(data))
        media["data"] = data
        calls.clear()
        assert not list(scan("gcs", settings, SCOPE, {}).content(None))
        assert any(path.startswith("/download") for path, _ in calls) == bool(data)
        assert run("reconcile")["root_ids"] == []
    broken = TALK + b"\n00:00:01:12 --> 00:00:02:00\n"
    for data in (b"\xff" + TALK, b"no subtitles", broken):
        item["size"] = str(len(data))
        media["data"] = data
        only_quarantined("gcs", settings, SCOPE)


def test_explicit_scope():
    for bucket in ("", "a/b", "abc?key", "gs://bucket", "a..b", "a" * 64):
        with pytest.raises(ConfigError, match="bucket"):
            Scope.parse({**SCOPE, "bucket": bucket})
    for prefix in ("", "/", "/docs/", " /", "a//b/", "a/../", "a\\b/", "%2e/"):
        with pytest.raises(ConfigError, match="prefix"):
            Scope.parse({**SCOPE, "prefix": prefix})
    for origin in ("https://user@host", "https://host/path", "https://host\n", "https://host?q"):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({"api_endpoint": origin, "access_token": {"env": "FYRR_TEST_GCS"}})


def test_changed_objects(gcs, monkeypatch):
    _, item, _, media, calls, _, settings = gcs

    def edit():
        item["generation"] = "124"
        media["headers"]["X-Goog-Generation"] = "124"

    [first] = next(scan("gcs", settings, SCOPE, {}).content(None)).changes.to_pylist()
    known = {first["root_id"]: first["source_revision"]}
    calls.clear()
    [listing] = scan("gcs", settings, SCOPE, known).listing(None)
    assert listing.complete and list(listing.root_ids) == list(known)
    assert [path for path, _ in calls] == [LIST] * 4
    item["name"] = "docs/new/../unsafe.md"
    with pytest.raises(ValueError, match="gcs_object_invalid"):
        next(scan("gcs", settings, SCOPE, known).listing(None))
    item["name"] = NAME
    edit()
    media["data"] = b" " * len(BODY)
    calls.clear()
    [listing] = scan("gcs", settings, SCOPE, known).listing(None)
    assert listing.complete and not listing.root_ids
    assert [path for path, _ in calls] == [LIST, LIST, DOWNLOAD] * 2
    media["data"] = BODY
    item["generation"] = media["headers"]["X-Goog-Generation"] = "123"

    check_content(
        monkeypatch,
        "gcs",
        settings,
        SCOPE,
        calls,
        2,
        edit,
        lambda: item.update(name="docs/新 name.md"),
    )


def test_repeated_blank_confirmation(gcs):
    _, item, page, media, _, _, settings = gcs
    page["items"] = [dict(item, name="docs/a.txt"), item]
    known = {}
    check_blank_retry(
        lambda **kw: scan("gcs", settings, SCOPE, known, **kw),
        known,
        lambda: media.update(status=200, data=b" " * len(BODY)),
        lambda: media.update(status=423),
        lambda: media.update(data=b"y" * len(BODY)),
    )


def test_retry_limit_leaves_room_for_new_files(gcs, monkeypatch):
    *_, settings = gcs
    names = ["a", *(f"b{i:03}" for i in range(252))]
    listings = iter(())
    pages = 1
    generation = "1"
    data = b"x"
    denied = set()
    reads = []

    def answer(request):
        url = urlsplit(request.url)
        if url.path != LIST:
            reads.append(url.path)
            if url.path.rsplit("%2F", 1)[-1].removesuffix(".txt") in denied:
                return 412, b"", {}
            return 200, data, {}
        number = int(parse_qs(url.query).get("pageToken", ["1"])[0])
        page = {"kind": "storage#objects"}
        if number < pages:
            page["nextPageToken"] = str(number + 1)
        else:
            page["items"] = [
                dict(
                    bucket="example",
                    name=f"docs/{name}.txt",
                    generation=generation if name.startswith("b") else "1",
                    size="1",
                )
                for name in next(listings, names)
            ]
        return 200, page, {}

    session = _http.session()
    session.mount(settings["api_endpoint"], WorldAdapter(answer))
    monkeypatch.setattr(_http, "session", lambda headers: session)
    known = {}
    cursor = None

    def sync(*, full=False):
        nonlocal cursor
        reads.clear()
        changes = []
        source = scan("gcs", settings, SCOPE, known, full=full)
        for batch in source.content(cursor):
            cursor = batch.cursor
            changes.extend(batch.changes.to_pylist())
        return changes

    known.update((row["root_id"], row["source_revision"]) for row in sync())
    denied = set(names[1:252])
    assert len(sync(full=True)) == 251
    denied = {"a"}
    assert len(sync(full=True)) == 1
    # A full confirmation sees a again under its published stamp.
    listings = iter([names[1:], names])
    assert not sync(full=True)
    denied.clear()
    assert not sync() and reads == [f"/download{LIST}/docs%2Fa.txt"]

    denied = set(names[1:])
    assert len(sync(full=True)) == 252
    assert len(sync()) == len(reads) == 251
    # Only b000 is missing until deletion confirmation. The other retries succeed.
    denied = set()
    listings = iter([names[:1] + names[2:], names])
    assert not sync() and len(reads) == 250
    data = b"y"
    [restored] = sync()
    assert restored["source_uri"].endswith("/b000.txt")
    assert len(reads) == 1 and reads[0].endswith("docs%2Fb000.txt")

    data = b"x"
    denied = set(names[1:])
    assert len(sync(full=True)) == 252
    # The last request goes to a saved retry. The next pass must reach z.
    pages = 9999
    names.append("z")
    with pytest.raises(ValueError, match="request_limit"):
        sync()
    assert len(reads) == 1 and "docs%2Fb" in reads[0]
    [added] = sync()
    assert added["source_uri"].endswith("/z.txt")
    assert len(reads) == 1 and reads[0].endswith("docs%2Fz.txt")

    known[added["root_id"]] = added["source_revision"]
    pages = 1
    assert len(sync()) == len(reads) == 251

    # Changed versions need no cursor space, even with more than 251 failures.
    generation = "2"
    assert len(sync()) == len(reads) == 252
    denied = set()
    assert len(sync()) == len(reads) == 252


def test_resume_past_request_limit(gcs, monkeypatch):
    *_, settings = gcs
    reads = []
    lists = []
    count = 10_500
    monkeypatch.setenv("ALICE", "alice")
    settings["profiles"] = [dict(user_id="alice", access_token={"env": "ALICE"})]
    locked = 0

    def answer(request):
        url = urlsplit(request.url)
        personal = request.headers["Authorization"] == "Bearer alice"
        if url.path != LIST:
            if not personal:
                reads.append(url.path)
                if int(url.path[-9:-4]) < locked:
                    return 423, b"", {}
            return 200, b"x", {}
        start = int(parse_qs(url.query).get("pageToken", ["0"])[0])
        lists.append(start)
        end = 5 if personal else min(start + 1000, count)
        items = [
            dict(bucket="example", name=f"docs/{n:05}.txt", generation="1", size="1")
            for n in range(start, end)
        ]
        page = {"kind": "storage#objects", "items": items}
        if not personal and end < count:
            page["nextPageToken"] = str(end)
        return 200, page, {}

    create = _http.session

    def session(headers):
        opened = create(headers)
        opened.mount(settings["api_endpoint"], WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_snapshot, "monotonic", lambda: 61 if reads else 0)
    known = {}
    cursor = None

    def source(**kwargs):
        return scan("gcs", settings, SCOPE, known, readers=[], **kwargs)

    def sync():
        nonlocal cursor
        for batch in source().content(cursor):
            if cursor is None:
                assert batch.changes.num_rows == len(reads) == 1
            cursor = batch.cursor
            known.update(
                zip(
                    batch.changes.column("root_id").to_pylist(),
                    batch.changes.column("source_revision").to_pylist(),
                    strict=True,
                )
            )

    with pytest.raises(ValueError, match="request_limit"):
        sync()
    assert len(lists) + len(reads) == _http.MAX_PAGES
    assert len(known) == len(reads)
    sync()
    assert len(known) == len(set(reads)) == len(reads) == count
    lists.clear()
    listing = list(source().listing(None))
    assert listing[-1].complete and sum(len(batch.root_ids) for batch in listing) == count
    assert len(lists) == 22 and len(reads) == count

    locked = 300
    with pytest.raises(ValueError, match="request_limit"):
        for batch in source(full=True).content(None):
            cursor = batch.cursor
    assert "*" in cursor
    for locked in (5, 1, 0):
        reads.clear()
        reader = source(related_cursors=[cursor])
        grants = [g for b in reader.permissions(None) for g in b.documents if g.readers]
        assert len(grants) == 5 - locked and len(reads) == 10
        reads.clear()
        users = next(source(related_cursors=[cursor]).members(None)).users
        assert bool(users) == bool(grants) and len(reads) == 10
    reads.clear()
    assert next(source().members(None)).users and not reads


def _serve(calls, failures):
    class Handler(JsonHandler):
        def do_POST(self):
            self.read_body()
            if self.path == "/fake/request_log":
                downloads = sum(path.startswith("/download/") for path in calls)
                result = {"downloads": downloads, "lists": len(calls) - downloads}
                calls.clear()
                return self.send_json(200, {"result": result})
            self.server.mode = self.path.removeprefix("/fake/")
            self.send_json(200, {"result": True})

        def do_GET(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            calls.append(self.path)
            generation = "122" if user == "bob" else "123"
            retry = self.server.mode in ("retry", "single_retry")
            if self.path.startswith("/download/"):
                if retry and self.path.startswith(DOWNLOAD):
                    if user == "primary":
                        return self.send_json(423, {})
                    if user == "alice":
                        generation = "122"
                if self.server.mode == "lock_before_bob":
                    if user == "alice":
                        return self.send_json(403, {})
                    if user == "bob":
                        self.server.mode = "locked"
                if self.server.mode == "locked":
                    return self.send_json(423, {})
                if user in failures:
                    return self.send_json(failures[user], {}, {"Retry-After": "0"})
                return self.send_json(200, BODY, {"X-Goog-Generation": generation})
            if "pageToken=" in self.path:
                return self.send_json(403, {})
            item = dict(bucket="example", name=NAME, size=str(len(BODY)), generation=generation)
            page = {"kind": "storage#objects", "items": [item]}
            if self.server.mode in ("pair", "retry"):
                page["items"].append(dict(item, name="docs/zz.txt"))
            if retry and user == "alice":
                item["generation"] = "122"
            if self.server.mode == "removed":
                item["name"] = "docs/placeholder.bin"
            if self.server.mode == "incomplete":
                page["nextPageToken"] = None
            if user == "partial":
                page["nextPageToken"] = "next"
            self.send_json(200, page)

    return Serving(Handler, mode="")


@pytest.mark.parametrize("interrupt", ["partial", "http_failure", "closed"])
def test_access_during_content_retry(monkeypatch, interrupt):
    monkeypatch.setenv("PRIMARY", "primary")
    monkeypatch.setenv("ALICE", "reader")
    failures = {}
    calls = []
    with _serve(calls, failures) as server:
        settings = dict(
            api_endpoint=server.endpoint,
            access_token={"env": "PRIMARY"},
            profiles=[dict(user_id="alice", access_token={"env": "ALICE"})],
        )
        known = {}

        def source(**kwargs):
            return scan("gcs", settings, SCOPE, known, readers=[], **kwargs)

        [row] = next(source().content(None)).changes.to_pylist()
        known[row["root_id"]] = row["source_revision"]
        server._http.mode = "retry"
        cursor = list(source(full=True).content(None))[-1].cursor
        monkeypatch.setattr(_snapshot, "BATCH_SECONDS", 0)
        retry = source().content(cursor)
        if interrupt == "http_failure":
            # The first download still returns 423. The next stops the walk.
            failures["primary"] = 401
            with pytest.raises(ValueError, match="http_failure"):
                for batch in retry:
                    cursor = batch.cursor
            failures.clear()
        elif interrupt == "closed":
            calls.clear()
            cursor = next(retry).cursor
            retry.close()
            assert not calls
            resumed = list(source().content(cursor))
            [added] = [r for b in resumed for r in b.changes.to_pylist()]
            assert added["source_uri"].endswith("/zz.txt")
            cursor = resumed[-1].cursor
        else:
            cursor = next(b.cursor for b in retry if b.changes.num_rows)
        permissions = next(source(related_cursors=[cursor]).permissions(None))
        members = next(source(related_cursors=[cursor]).members(None))
        assert not permissions.documents[0].readers and not members.users
        list(retry)


def test_reader_generations(monkeypatch, subtests):
    profiles = []
    for user in ("primary", "alice", "bob", "partial"):
        env = "FYRR_GCS_" + user.upper()
        monkeypatch.setenv(env, user)
        if user != "primary":
            profiles.append({"user_id": user, "access_token": {"env": env}})

    calls = []
    failures = {}
    with _serve(calls, failures) as server:
        settings = dict(
            api_endpoint=server.endpoint,
            access_token={"env": "FYRR_GCS_PRIMARY"},
            profiles=profiles,
        )
        known = {}

        def run(kind="permissions", **kwargs):
            connector = scan("gcs", settings, SCOPE, known, readers=[], **kwargs)
            return next(getattr(connector, kind)(None))

        [change] = run("content").changes.to_pylist()
        known[change["root_id"]] = change["source_revision"]
        assert not change["readers"] and change["permission_revision"] == "fyrr:require-proof:v1"
        assert run().documents[0].readers == ("usr:profile:docs:alice",)
        calls.clear()
        [grant] = run().documents
        assert grant.readers == ("usr:profile:docs:alice",)
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{change['source_revision']}:")
        assert len(calls) == 10 + 6
        assert sum(p.startswith(DOWNLOAD) for p in calls) == 6
        assert [user.id for user in run("members").users] == ["profile:docs:alice"]
        # One list and one download per account. The primary probe after
        # Bob's failure also verifies the bytes matched by Alice.
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 2)
            patch.setitem(settings, "profiles", [profiles[1], profiles[0]])
            patch.setitem(failures, "bob", 401)
            calls.clear()
            assert run(related_cursors=["a" * 32 + ":*"]).documents == [grant]
            assert sum(p.startswith(DOWNLOAD) for p in calls) == 2 * 3
        pending = ["a" * 32 + ":" + change["source_revision"].partition(":")[2]]
        failures["primary"] = 423
        for cursors in (pending, ["verify-all-files"]):
            assert not run(related_cursors=cursors).documents[0].readers
            assert not run("members", related_cursors=cursors).users
        for status, reason in ((401, "http_failure"), (503, "transient_failure")):
            failures["primary"] = status
            with monkeypatch.context() as patch:
                patch.setattr(_http.time, "sleep", lambda wait: None)
                with pytest.raises(ValueError, match=reason):
                    run(related_cursors=["verify-all-files"])
        failures["primary"] = 401
        with pytest.raises(ValueError, match="http_failure"):
            run(related_cursors=pending)
        with monkeypatch.context() as patch:
            patch.setattr(_http.time, "sleep", lambda wait: None)
            for cursor in ("a" * 32 + ":*", "verify-all-files"):
                for status, reason in (
                    (401, "http_failure"),
                    (423, "http_failure"),
                    (429, "rate_limited"),
                    (500, "transient_failure"),
                    (503, "transient_failure"),
                ):
                    failures.update(primary=status, alice=status, bob=status, partial=status)
                    with (
                        subtests.test(cursor=cursor, status=status),
                        pytest.raises(ValueError, match=reason),
                    ):
                        run(related_cursors=[cursor])
        failures.clear()
        failures.update(primary=401, alice=403)
        with pytest.raises(ValueError, match="http_failure"):
            run("members", related_cursors=["verify-all-files"])
        failures.clear()
        assert run(related_cursors=pending).documents == [grant]
        legacy = "123-d33e2828bdc94752f3a40da6a8505458d89040236d2727b82c0b2760b292ae94"
        known[change["root_id"]] = legacy
        assert run().documents[0].permission_revision.startswith(f"fyrr:proof:v1:{legacy}:")
        known[change["root_id"]] = change["source_revision"]
        for code in (401, 403, 423):
            failures["alice"] = code
            assert not run().documents[0].readers
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 1)
            with pytest.raises(ValueError, match="request_limit"):
                run()
        with monkeypatch.context() as patch:
            patch.setattr(_http.time, "sleep", lambda wait: None)
            failures["alice"] = 500
            assert not run().documents[0].readers
            failures.update(primary=503, alice=503, bob=503, partial=503)
            with pytest.raises(ValueError, match="transient_failure"):
                run()
        failures.clear()
        failures.update(alice=403, bob=403)
        calls.clear()
        assert not run().documents[0].readers
        assert sum(p.startswith(DOWNLOAD) for p in calls) == 6 + 2
        failures.clear()
        monkeypatch.setenv("FYRR_GCS_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            run()
        profiles[0]["access_token"] = {"env": "FYRR_GCS_PRIMARY"}
        with pytest.raises(ConfigError, match="dedicated token"):
            run("content")
        profiles.append(profiles[0])
        with pytest.raises(ConfigError, match="duplicate user ID"):
            run("content")


if __name__ == "__main__":
    with _serve([], {}) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
