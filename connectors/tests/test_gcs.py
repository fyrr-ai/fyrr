"""Google Cloud Storage JSON API through the installed provider."""

import hashlib
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving

from fyrr_connectors import testkit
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
            if url.path.startswith(f"/download{LIST}/"):
                return self.send_json(media["status"], media["data"], media["headers"])
            self.send_json(404, {})

    page_headers: dict[str, str] = {}
    with Serving(Handler) as server:

        def run(kind="content", prefix="docs/", *, documents=False):
            return testkit.run_sync(
                "gcs",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_TEST_GCS"},
                },
                scope={**SCOPE, "prefix": prefix, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, item, page, media, calls, page_headers


def test_generation_and_subpaths(gcs):
    run, item, page, media, calls, _ = gcs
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
    run, item, page, media, calls, headers = gcs
    {"page": page, "item": item, "media": media, "headers": headers}[target].update(patch)
    with pytest.raises(
        ValueError, match="^http_failure$" if error == "http" else f"^gcs_{error}_invalid$"
    ):
        run("reconcile")
    assert len(calls) == {"headers": 1, "media": 3}.get(target, 2)


def test_quarantine(gcs):
    run, item, _, media, calls, _ = gcs
    item.update(name="docs/z.txt", size="1")
    media["data"] = b"\xff"
    [invalid] = run()["changes"]
    assert invalid["sections"] == [{"text": "\0"}]
    item["contentEncoding"] = "gzip"
    media["data"] = b"A"
    calls.clear()
    [encoded] = run()["changes"]
    assert encoded["sections"] == [{"text": "\0"}]
    assert all(path == LIST for path, _ in calls)
    del item["contentEncoding"]
    item["size"] = str(testkit.DEFAULT_LIMITS.document_max_bytes + 1)
    calls.clear()
    [large] = run()["changes"]
    assert large["root_id"] == invalid["root_id"] and large["sections"] == [{"text": "\0"}]
    assert all(path == LIST for path, _ in calls)


def test_optional_documents(gcs):
    run, item, page, media, calls, _ = gcs
    page["items"] = [item]
    for ext, data, text in (("PDF", pdf(), "Document number 42"), ("docx", word("文書"), "文書")):
        name = f"docs/file.{ext}"
        item.update(name=name, size=str(len(data)))
        media["data"] = data
        calls.clear()
        assert run("reconcile")["root_ids"] == []
        assert all(path == LIST for path, _ in calls)
        [change] = run(documents=True)["changes"]
        assert change["sections"] == [{"text": name + "\n\n" + text}]
    for ext in ("xlsx", "PPTX", "docx"):
        item.update(name=f"docs/file.{ext}", size="3")
        media["data"] = b"bad"
        [change] = run(documents=True)["changes"]
        assert change["sections"] == [{"text": "\0"}]
    media["data"] = word("")
    item["size"] = str(len(media["data"]))
    assert run("reconcile", documents=True)["root_ids"] == []
    with patch("fyrr_connectors._files.subprocess.run") as worker:
        worker.return_value.returncode = 127
        with pytest.raises(ValueError, match="document_worker_failed"):
            run(documents=True)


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


def test_reader_generations(monkeypatch):
    profiles = []
    for user in ("primary", "alice", "bob", "partial"):
        env = "FYRR_GCS_" + user.upper()
        monkeypatch.setenv(env, user)
        if user != "primary":
            profiles.append({"user_id": user, "access_token": {"env": env}})

    class Handler(JsonHandler):
        def do_GET(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            generation = "122" if user == "bob" else "123"
            if self.path.startswith(DOWNLOAD):
                return self.send_json(200, BODY, {"X-Goog-Generation": generation})
            if "pageToken=" in self.path:
                return self.send_json(403, {})
            item = dict(bucket="example", name=NAME, size=str(len(BODY)), generation=generation)
            page = {"kind": "storage#objects", "items": [item]}
            if user == "partial":
                page["nextPageToken"] = "next"
            self.send_json(200, page)

    with Serving(Handler) as server:

        def run(kind="permissions"):
            return testkit.run_sync(
                "gcs",
                kind,
                permissions="sync",
                readers=[],
                scope=SCOPE,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_GCS_PRIMARY"},
                    "profiles": profiles,
                },
            ).documents[-1]["body"]

        [change] = run("content")["changes"]
        assert (
            not change.get("readers") and change["permission_revision"] == "fyrr:require-proof:v1"
        )
        [grant] = run()["documents"]
        assert grant["readers"] == ["usr:profile:testkit-source:alice"]
        assert grant["permission_revision"].startswith(
            f"fyrr:proof:v1:{change['source_revision']}:"
        )
        assert [user["id"] for user in run("members")["users"]] == ["profile:testkit-source:alice"]
        monkeypatch.setenv("FYRR_GCS_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            run()
        profiles[0]["access_token"] = {"env": "FYRR_GCS_PRIMARY"}
        with pytest.raises(ConfigError, match="dedicated token"):
            run("content")
        profiles.append(profiles[0])
        with pytest.raises(ConfigError, match="duplicate user ID"):
            run("content")
