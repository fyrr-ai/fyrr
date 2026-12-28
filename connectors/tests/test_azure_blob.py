"""Loopback Azure Blob REST scans through the installed provider."""

import hashlib
import json
import sys
from contextlib import contextmanager
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, quote, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from file_scans import TALK, check_content, check_quarantine, only_quarantined, talk_sections
from file_scans import scan as file_scan

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors.azure_blob.config import Scope, Settings
from fyrr_connectors.azure_blob.connector import _matches_endpoint
from fyrr_connectors.config import ConfigError

PREFIX = "tým/docs/"
NAME = PREFIX + "notes/Úvod #1?.MD"
BODY = "\ufeffPříručka 🦊".encode()
MARKER = "a+/="
ETAG = '"0xABC"'
SCOPE = {"container": "team-docs", "prefix": PREFIX}
PATH = "/team-docs/" + quote(NAME)
LONG_NAME = PREFIX + "z" * 512 + ".txt"


def test_azurite_endpoint_must_echo_the_local_account():
    local = "https://devstoreaccount1.blob.localhost:10000"
    cloud = "https://devstoreaccount1.blob.core.windows.net"
    assert _matches_endpoint(local, local + "/devstoreaccount1")
    assert not _matches_endpoint(local, local + "/other")
    assert not _matches_endpoint(local, cloud + "/devstoreaccount1")
    assert not _matches_endpoint(cloud, cloud + "/devstoreaccount1")


@pytest.fixture
def azure(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_AZURE", "synthetic")
    with _serve() as fixture:
        yield fixture


@contextmanager
def _serve():
    requests = []
    calls = []
    versions = {"synthetic": "0xABC"}
    download: dict = {"status": 200, "body": BODY, "headers": {"ETag": ETAG}}

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/fake/request_log":
                result = {"total": len(requests), "personal": requests.count("alice")}
                requests.clear()
                return self.send_json(200, {"result": result})
            self.send_json(404, {})

        def do_GET(self):
            token = self.headers.get("Authorization", "").removeprefix("Bearer ")
            requests.append(token)
            if (
                token not in versions
                or self.headers["Authorization"] != "Bearer " + token
                or not self.headers.get("x-ms-date")
                or not self.headers.get("x-ms-version")
            ):
                status = {"denied-marker": 403, "limited-marker": 429}
                return self.send_json(status.get(token, 401), {"error": "response-marker"})
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            calls.append((url.path, query, self.headers.get("If-Match")))
            if url.path == "/team-docs":
                page = pages[1 if "marker" in query else 0]
                if "marker" in query:
                    if versions[token] == "broken":
                        return self.send_json(403, {})
                    page = page.replace("0xABC", versions[token])
                return self.send_json(200, page.encode(), {"Content-Type": "application/xml"})
            if download.get("outage") and url.path == PATH:
                return self.send_json(503, {})
            if token == download.get("denied"):
                return self.send_json(403, {})
            if self.path.endswith(("/first.txt", "/last.txt")) and self.headers["If-Match"] == ETAG:
                return self.send_json(200, BODY, {"ETag": ETAG})
            if self.path == "/team-docs/" + quote(PREFIX + "first.txt"):
                return self.send_json(200, b"x", {"ETag": '"first"'})
            if self.path.startswith("/team-docs/" + quote(PREFIX)):
                if versions[token] != "0xABC":
                    return self.send_json(200, BODY, {"ETag": f'"{versions[token]}"'})
                return self.send_json(**download)
            self.send_json(404, {})

    with Serving(Handler) as server:
        head = (
            f'<EnumerationResults ServiceEndpoint="{server.endpoint}/" ContainerName="team-docs">'
            f"<Prefix>{PREFIX}</Prefix>"
        )
        pages = [
            head + f"<Blobs><Blob><Name>{PREFIX}skip.pdf</Name></Blob>"
            f"<Blob><Name>{PREFIX}folder.txt</Name><Properties><ResourceType>directory</ResourceType>"
            "</Properties></Blob></Blobs>"
            f"<NextMarker>{MARKER}</NextMarker></EnumerationResults>",
            head + f"<Marker>{MARKER}</Marker><Blobs><Blob><Name>{NAME}</Name>"
            "<VersionId>2024-01-03T00:00:00Z</VersionId><IsCurrentVersion>true</IsCurrentVersion>"
            f"<Properties><Content-Encoding/><Etag>0xABC</Etag><Content-Length>{len(BODY)}</Content-Length>"
            "</Properties></Blob></Blobs><NextMarker/></EnumerationResults>",
        ]

        def run(kind="content", documents=False):
            return testkit.run_sync(
                "azure-blob",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_TEST_AZURE"},
                },
                scope={**SCOPE, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, pages, download, calls, server.endpoint, versions


def test_app_renewal(azure, monkeypatch, caplog, capsys):
    _, pages, _, _, endpoint, _ = azure
    origin = "https://example.blob.core.windows.net"
    tenant = "11111111-1111-4111-8111-111111111111"
    client = "22222222-2222-4222-8222-222222222222"
    secret = "marker-secret+&="
    caplog.set_level("DEBUG")
    monkeypatch.setenv("SECRET", secret)
    monkeypatch.setenv("ALICE", "marker-alice")
    monkeypatch.setenv("BOB", "marker-bob")
    app = dict(tenant_id=tenant, client_id=client, client_secret={"env": "SECRET"})
    profiles = [
        {"user_id": user, "access_token": {"env": user.upper()}} for user in ("alice", "bob")
    ]
    source = dict(
        provider="azure-blob",
        source_id="docs",
        permissions="sync",
        settings=dict(app=app, api_endpoint=origin, profiles=profiles),
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    listing = "/team-docs"
    calls, issued = [], []
    now = 0
    login = api = 200
    invalid = None
    original = _http.session

    def answer(request):
        nonlocal now
        auth = request.headers.get("Authorization")
        assert "Cookie" not in request.headers
        if request.url == f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token":
            assert (
                request.method == "POST" and auth is None and "x-ms-version" not in request.headers
            )
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert parse_qs(request.body) == {
                "grant_type": ["client_credentials"],
                "client_id": [client],
                "client_secret": [secret],
                "scope": ["https://storage.azure.com/.default"],
            }
            if login != 200:
                return login, {"error": secret}, {"Location": "https://other.example/leak"}
            if invalid is not None:
                return 200, invalid, {}
            token = f"marker-issued-{len(issued)}"
            issued.append("Bearer " + token)
            return 200, {"access_token": token, "expires_in": 100}, {"Set-Cookie": "id=login"}
        url = urlsplit(request.url)
        assert request.method == "GET" and request.url.startswith(origin + "/")
        assert url.path in (listing, PATH)
        assert request.headers.get("If-Match") == (ETAG if url.path == PATH else None)
        calls.append((url.path, auth))
        if api != 200 and url.path == failure_path:
            return api, {"error": auth}, {"Retry-After": "0"}
        if (
            auth == "Bearer marker-alice"
            or len(issued) == 2
            or (len(issued) == 3 and url.path == PATH)
        ):
            return 401, {"error": auth}, {}
        if url.path == PATH:
            return 200, BODY, {"Content-Length": str(len(BODY)), "ETag": ETAG}
        if len(issued) == 1:
            now += 95
        page = pages[1 if "marker" in parse_qs(url.query) else 0]
        return 200, page.replace(endpoint, origin).encode(), {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now)
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    [batch] = runtime.open_connector(source).content(None)
    [row] = batch.changes.to_pylist()
    one, two, three, four = issued
    assert calls == [(listing, one), (listing, two), (listing, three), (PATH, three), (PATH, four)]
    output = [row, batch.cursor]
    calls.clear()
    known = {row["root_id"]: row["source_revision"]}

    def permissions():
        entries = iter([list(known.items())])
        scan = runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(entries, []))
        )
        return next(scan.permissions(None)).documents

    [grant] = permissions()
    assert grant.readers == ("usr:profile:docs:bob",)
    assert calls.count((listing, "Bearer marker-alice")) == 2
    assert calls.count((PATH, "Bearer marker-bob")) == 2
    assert len(issued) == 5
    with monkeypatch.context() as patch:
        patch.setenv("ALICE", secret)
        with pytest.raises(ConfigError, match="dedicated token"):
            permissions()
        patch.setitem(profiles[0]["access_token"], "env", "SECRET")
        with pytest.raises(ConfigError, match="dedicated token"):
            runtime.open_connector(source)

    for login, status, path, count, cause in [
        (307, 200, listing, 0, "other"),
        (400, 200, listing, 0, "credential_refused"),
        (401, 200, listing, 0, "credential_refused"),
        (403, 200, listing, 0, "permission_missing"),
        (429, 200, listing, 0, "rate_limited"),
        (500, 200, listing, 0, "other"),
        (503, 200, listing, 0, "other"),
        (200, 401, listing, 2, "credential_refused"),
        (200, 401, PATH, 4, "credential_refused"),
        (200, 403, listing, 1, "permission_missing"),
        (200, 429, listing, 6, "rate_limited"),
        (200, 500, listing, 6, "other"),
        (200, 503, PATH, 8, "other"),
    ]:
        api, failure_path = status, path
        calls.clear()
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            next(runtime.open_connector(source).content(None))
        report = host._failure(failure.value)
        assert len(calls) == count and report["cause"] == cause
        assert (report["code"] == "azure_blob_token_refused") == (login in (400, 401))
        output.extend([str(failure.value), report])
    login = api = 200
    valid = {"access_token": "marker-issued", "expires_in": 100}
    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(valid).encode(),
        [],
        {"access_token": "marker-issued"},
        {"expires_in": 100},
        valid | {"error": secret},
        valid | {"access_token": "bad token"},
        *(valid | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5)),
    ):
        invalid = body
        with pytest.raises(ValueError, match=r"^azure_blob_token_invalid$") as failure:
            next(runtime.open_connector(source).content(None))
        output.extend([str(failure.value), host._failure(failure.value)])
    for settings in ({}, {"app": app, "access_token": {"env": "ALICE"}}):
        with pytest.raises(ConfigError, match="exactly one"):
            Settings.parse({"api_endpoint": origin, **settings})
    for other in (
        endpoint,
        origin + ".other.test",
        origin + ":8080",
        "https://example.z51.blob.storage.azure.net",
        origin.replace("example", "a.b"),
    ):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({"api_endpoint": other, "app": app})
    output.extend([caplog.text, *capsys.readouterr()])
    assert "marker-" not in str(output)


def test_recursive_listing_and_conditional_download(azure):
    run, pages, _, calls, endpoint, _ = azure
    [change] = run()["changes"]
    query = {"restype": ["container"], "comp": ["list"], "prefix": [PREFIX], "maxresults": ["1000"]}
    assert calls == [
        ("/team-docs", query, None),
        ("/team-docs", {**query, "marker": [MARKER]}, None),
        (PATH, {}, ETAG),
    ]
    assert (
        change["root_id"] == "azure-blob:" + hashlib.sha256((endpoint + PATH).encode()).hexdigest()
    )
    assert change["readers"] == ["grp:testkit"]
    assert change["metadata"] == {
        "title": "Úvod #1?.MD",
        "source_type": "azure-blob",
        "source_uri": endpoint + PATH,
        "project": "team-docs",
        "labels": [],
    }
    assert change["sections"] == [{"text": "Úvod #1?.MD\n\nPříručka 🦊"}]
    pages[1] = pages[1].replace("0xABC", ETAG)
    listing = run("reconcile")
    assert listing["complete"] and listing["root_ids"] == [change["root_id"]]
    pages[1] = pages[1].replace(NAME, LONG_NAME)
    [long_name] = run()["changes"]
    assert long_name["root_id"] != change["root_id"]
    assert long_name["metadata"]["source_uri"] == endpoint + "/team-docs/" + quote(LONG_NAME)
    pages[1] = pages[1].split("<Blobs>")[0] + "<Blobs/><NextMarker/></EnumerationResults>"
    empty = run("reconcile")
    assert empty["complete"] and not empty["root_ids"]


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("team-docs", "other"),
        ("ServiceEndpoint", "Other"),
        ('ServiceEndpoint="', 'ServiceEndpoint="https://other.invalid/'),
        ("<Blobs>", "<MaxResults>1</MaxResults><Blobs>"),
        (NAME, PREFIX + "skip.pdf"),
        (f"<Prefix>{PREFIX}", "<Prefix>other/"),
        (f"<Marker>{MARKER}", "<Marker>wrong"),
        ("<NextMarker/>", ""),
        ("<NextMarker/>", "<NextMarker/>more"),
        ("<NextMarker/>", "<NextMarker/><NextMarker/>"),
        ("<NextMarker/>", f"<NextMarker>{MARKER}</NextMarker>"),
        ("<NextMarker/>", "<NextMarker> </NextMarker>"),
        ("</EnumerationResults>", ""),
        ("<EnumerationResults", "<!DOCTYPE EnumerationResults><EnumerationResults"),
        ("<Blobs>", "<Blobs><BlobPrefix/>"),
        ("<Name>", '<Name Encoded="true">'),
        ("<Blob>", "<Blob><Deleted>true</Deleted>"),
        (">true</IsCurrentVersion>", ">false</IsCurrentVersion>"),
        (NAME, "tým/docs-other/file.md"),
        (NAME, PREFIX + "../file.md"),
        (NAME, PREFIX + "%252e%252e/file.md"),
        (NAME, PREFIX + "dir\\file.md"),
        (NAME, PREFIX + "/file.md"),
        ("<Properties>", "<Properties><ResourceType>unknown</ResourceType>"),
        ("0xABC", "*"),
        ("0xABC", '"a", "b"'),
        ("<Content-Length>", "<Content-Length>-"),
    ],
)
def test_incomplete_listing(azure, before, after):
    run, pages, _, calls, _, _ = azure
    pages[1] = pages[1].replace(before, after)
    with pytest.raises(ValueError, match=r"^azure_blob_"):
        run("reconcile")
    assert len(calls) == 2 and all(path == "/team-docs" for path, _, _ in calls)


@pytest.mark.parametrize(
    "change",
    [
        {"headers": {}},
        {"headers": {"ETag": '"0xDEF"'}},
        {"body": BODY[:-1]},
        {"headers": {"ETag": ETAG, "Content-Range": "bytes 0-5/20"}},
        {"status": 302, "headers": {"Location": "/other"}},
        {"status": 206},
        {"status": 412},
        {"headers": {"ETag": ETAG, "Content-Encoding": "unknown"}},
    ],
)
def test_incomplete_download(azure, change):
    run, _, download, calls, _, _ = azure
    download.update(change)
    with pytest.raises(
        ValueError, match=r"^(azure_blob_changed|azure_blob_partial_response|http_failure)$"
    ):
        run("reconcile")
    assert len(calls) == 3


def test_quarantine_keeps_blob_identity(azure):
    _, pages, download, calls, endpoint, _ = azure
    settings = dict(api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"})
    pages[1] = pages[1].replace("<Content-Encoding/>", "<Content-Encoding>gzip</Content-Encoding>")
    encoded = only_quarantined("azure-blob", settings, SCOPE)
    assert encoded["sections"] == [{"text": "\0"}]
    assert len(calls) == 2
    pages[1] = pages[1].replace(">gzip<", ">Identity<")
    pages[1] = pages[1].replace("<Properties>", "<Properties><AccessTier>Archive</AccessTier>")
    assert only_quarantined("azure-blob", settings, SCOPE) == encoded
    assert len(calls) == 4
    pages[1] = pages[1].replace(">Archive<", ">Cool<")
    download["headers"]["Content-Encoding"] = "Identity"
    download["body"] = b"\xff" * len(BODY)
    invalid = only_quarantined("azure-blob", settings, SCOPE)
    assert invalid["sections"] == [{"text": "\0"}]
    assert len(calls) == 7 and invalid["root_id"] == encoded["root_id"]
    calls.clear()
    pages[1] = pages[1].replace(
        f">{len(BODY)}<", f">{testkit.DEFAULT_LIMITS.document_max_bytes + 1}<"
    )
    large = only_quarantined("azure-blob", settings, SCOPE)
    assert large["root_id"] == invalid["root_id"]
    assert large["sections"] == [{"text": "\0"}]
    assert len(calls) == 2


def test_explicit_scope(azure):
    for container in ("", "ab", "bad--name", "a/b", "-docs", "Docs", "bad\n"):
        with pytest.raises(ConfigError, match="container"):
            Scope.parse({**SCOPE, "container": container})
    for prefix in ("", "/", " ", "/a", "docs//", "dir/../", "%2e%2e/", "dir\\", "a/./b"):
        with pytest.raises(ConfigError, match="prefix"):
            Scope.parse({**SCOPE, "prefix": prefix})
    settings = {"access_token": {"env": "FYRR_TEST_AZURE"}}
    for origin in ("https://user@host", "https://host/path", "https://host?a", "https://host\n"):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({**settings, "api_endpoint": origin})


@pytest.mark.parametrize("encoded", [False, True])
def test_mixed_files(azure, encoded):
    run, pages, download, calls, endpoint, _ = azure
    settings = dict(api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"})
    item = pages[1][pages[1].index("<Blob>") : pages[1].index("</Blobs>")]
    names = (PREFIX + "first.txt", PREFIX + "%252fother.txt", NAME, PREFIX + "last.txt")
    pages[1] = pages[1].replace(item, "".join(item.replace(NAME, name) for name in names))
    if encoded:
        pages[1] = pages[1].replace(
            "<Name>" + names[1], '<Name Encoded="true">' + quote(PREFIX + "bad\0.txt")
        )
    download["headers"]["ETag"] = '"changed"'
    expected = ["/team-docs"] * 2 + [
        "/team-docs/" + quote(name) for name in (names[0], NAME, names[-1])
    ]
    check_quarantine(
        "azure-blob",
        settings,
        SCOPE,
        calls,
        expected,
        lambda: download.update(headers={"ETag": ETAG}),
        lambda: download.update(headers={"ETag": '"changed"'}),
    )
    download["status"] = 403
    assert run()["changes"][2]["sections"] == [{"text": "\0"}]
    download["body"] = b"<Error><Code>AuthorizationPermissionMismatch</Code></Error>"
    assert run()["changes"][2]["sections"] == [{"text": "\0"}]
    if encoded:
        download["headers"]["x-ms-error-code"] = "AuthenticationFailed"
    else:
        download["body"] = b"<Error><Code>AuthenticationFailed</Code></Error>"
    with pytest.raises(ValueError, match="http_failure"):
        run()
    download["status"] = 401
    with pytest.raises(ValueError, match="http_failure"):
        run()


def test_documents(azure, monkeypatch):
    run, pages, download, calls, endpoint, _ = azure
    settings = dict(api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"})
    pages[0] = pages[0].replace("skip.pdf", "skip.bin")
    original = pages[1]
    for suffix, data, expected in (
        ("PDF", pdf(), "Document number 42"),
        ("docx", word("Příliš"), "Příliš"),
        ("docx", word(""), None),
        ("docx", b"bad", "\0"),
        ("XlSx", b"bad", "\0"),
        ("pptx", b"bad", "\0"),
    ):
        pages[1] = original.replace(NAME, PREFIX + "file." + suffix).replace(
            f">{len(BODY)}<", f">{len(data)}<"
        )
        download["body"] = data
        calls.clear()
        assert run("reconcile")["root_ids"] == []
        assert all(path == "/team-docs" for path, _, _ in calls)
        if expected is None:
            assert run("reconcile", documents=True)["root_ids"] == []
        elif expected == "\0":
            only_quarantined("azure-blob", settings, dict(SCOPE, include_documents=True))
        else:
            [change] = run(documents=True)["changes"]
            assert change["sections"][0]["text"].endswith(expected)
    monkeypatch.setattr(sys, "executable", "/bin/false")
    with pytest.raises(RuntimeError, match="document_worker_failed"):
        run(documents=True)


def test_subtitles(azure):
    run, pages, download, _, _, _ = azure
    pages[1] = (
        pages[1].replace(NAME, PREFIX + "talk.vtt").replace(f">{len(BODY)}<", f">{len(TALK)}<")
    )
    download["body"] = TALK
    [change] = run()["changes"]
    assert change["sections"] == talk_sections("talk.vtt")


def test_changed_blobs(azure, monkeypatch):
    _, pages, _, calls, endpoint, versions = azure
    settings = dict(api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"})

    [first] = next(file_scan("azure-blob", settings, SCOPE, {}).content(None)).changes.to_pylist()
    known = {first["root_id"]: first["source_revision"]}
    original = pages[1]
    pages[1] = original.replace(NAME, PREFIX + "../unsafe.md")
    with pytest.raises(ValueError, match="azure_blob_path_invalid"):
        next(file_scan("azure-blob", settings, SCOPE, known).listing(None))
    pages[1] = original
    pages[0] = pages[0].replace("skip.pdf", "sub//x.png")

    def rename():
        pages[1] = pages[1].replace(NAME, PREFIX + "新 name.md")

    check_content(
        monkeypatch,
        "azure-blob",
        settings,
        SCOPE,
        calls,
        2,
        lambda: versions.update(synthetic="second"),
        rename,
    )


def test_resume_after_limit(azure, monkeypatch):
    _, pages, _, calls, endpoint, _ = azure
    settings = dict(api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"})
    pages[0] = pages[0].replace(
        "skip.pdf</Name>",
        "first.txt</Name><Properties><Etag>first</Etag><Content-Length>1</Content-Length></Properties>",
    )
    monkeypatch.setattr(_http, "MAX_PAGES", 3)
    batches = file_scan("azure-blob", settings, SCOPE, {}).content(None)
    batch = next(batches)
    [first] = batch.changes.to_pylist()
    with pytest.raises(ValueError, match="request_limit"):
        next(batches)
    known = {first["root_id"]: first["source_revision"]}
    calls.clear()
    [rest] = file_scan("azure-blob", settings, SCOPE, known).content(batch.cursor)
    assert rest.changes.num_rows == 1 and len(calls) == 3 and calls[-1][0] == PATH
    [second] = rest.changes.to_pylist()
    known[second["root_id"]] = second["source_revision"]
    calls.clear()
    [listing] = file_scan("azure-blob", settings, SCOPE, known).listing(None)
    assert listing.complete and set(listing.root_ids) == known.keys() and len(calls) == 4


def test_reader_revisions(azure, monkeypatch):
    _, pages, download, calls, endpoint, versions = azure
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_TEST_AZURE_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append(dict(user_id=user, access_token={"env": env}))
    source = dict(
        source_id="docs",
        provider="azure-blob",
        permissions="sync",
        settings=dict(
            api_endpoint=endpoint, access_token={"env": "FYRR_TEST_AZURE"}, profiles=profiles
        ),
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    # A failed second page must invalidate even an earlier successful download.
    pages[0] = pages[0].replace(
        "skip.pdf</Name>",
        "first.txt</Name><Properties><Etag>first</Etag><Content-Length>1</Content-Length></Properties>",
    )
    revisions = {}
    for version in ("old", "new"):
        versions["synthetic"] = version
        rows = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        revisions[version] = {row["root_id"]: row["source_revision"] for row in rows}
    first, second = revisions["old"]
    assert revisions["old"][second] != revisions["new"][second]

    def scan(indexed):
        known = revisions[indexed]
        batches = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(batches, []))
        )

    versions.update(synthetic="old", alice="old", bob="old")
    assert all(len(g.readers) == 2 for g in next(scan("old").permissions(None)).documents)
    calls.clear()
    assert all(len(g.readers) == 2 for g in next(scan("old").permissions(None)).documents)
    assert sum(path == "/team-docs" for path, _, _ in calls) == 12
    assert len(calls) == 12 + 8
    download["denied"] = "alice"
    assert all(
        g.readers == ("usr:profile:docs:bob",)
        for g in next(scan("old").permissions(None)).documents
    )
    del download["denied"]
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 3)
        with pytest.raises(ValueError, match="request_limit"):
            next(scan("old").permissions(None))
    with monkeypatch.context() as patch:
        patch.setattr(_http.time, "sleep", lambda wait: None)
        patch.setitem(download, "outage", True)
        with pytest.raises(ValueError, match="transient_failure"):
            next(scan("old").permissions(None))
    for indexed, current, alice in product(revisions, revisions, ("old", "new", "broken")):
        versions.update(synthetic=current, alice=alice)
        [batch] = scan(indexed).permissions(None)
        assert [grant.root_id for grant in batch.documents] == sorted((first, second))
        for grant in batch.documents:
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, version in (("alice", alice), ("bob", "old"))
                if version != "broken" and (grant.root_id == first or indexed == current == version)
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[indexed][grant.root_id]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)
    assert [user.id for user in next(scan("new").members(None)).users] == ["profile:docs:bob"]
    versions["synthetic"] = "broken"
    with pytest.raises(ValueError, match="http_failure"):
        next(scan("new").permissions(None))
    calls.clear()
    monkeypatch.setenv("FYRR_TEST_AZURE_ALICE", "synthetic")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan("new").permissions(None))
    profiles[0]["access_token"] = profiles[1]["access_token"]
    with pytest.raises(ConfigError, match="dedicated token"):
        scan("new")
    profiles[0]["user_id"] = "bob"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan("new")
    assert not calls


if __name__ == "__main__":
    with _serve() as (*_, endpoint, versions):
        versions["alice"] = versions["synthetic"]
        print(json.dumps({"endpoint": endpoint}), flush=True)
        sys.stdin.read()
