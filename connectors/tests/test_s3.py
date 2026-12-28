"""Signed S3 requests through the installed provider and a loopback server."""

import hashlib
import sys
from dataclasses import asdict
from datetime import UTC, datetime
from http.client import HTTPMessage
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import pdf, word
from fake_http import Answer, JsonHandler, Serving, WorldAdapter
from file_scans import TALK, check_quarantine, only_quarantined, talk_sections

from fyrr_connectors import _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.s3.config import Scope, Settings

SETTINGS = {
    "access_key_id": {"env": "FYRR_TEST_S3_KEY"},
    "secret_access_key": {"env": "FYRR_TEST_S3_SECRET"},
    "session_token": {"env": "FYRR_TEST_S3_TOKEN"},
    "region": "eu-central-1",
}
SCOPE = {"bucket": "example", "prefix": "Team +/"}
LIST = "/example?list-type=2&prefix=Team%20%2B%2F"
NEXT = LIST + "&continuation-token=c%2B%2F%3D"
GET = "/example/Team%20%2B/sub/%C3%9Avod%20%23%3F%25.MD"
BODY = "Žluťoučký 🦊".encode()
START = """<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>example</Name><Prefix>Team +/</Prefix><KeyCount>1</KeyCount>"""
FIRST = (
    START
    + """
<IsTruncated>true</IsTruncated><NextContinuationToken>c+/=</NextContinuationToken>
<Contents><Key>Team +/skip.pdf</Key><Size>0</Size><ETag>"other"</ETag></Contents>
</ListBucketResult>"""
)
LAST = (
    START
    + f"""
<ContinuationToken>c+/=</ContinuationToken><IsTruncated>false</IsTruncated>
<Contents><Key>Team +/sub/Úvod #?%.MD</Key><Size>{len(BODY)}</Size><ETag>"abc-2"</ETag></Contents>
</ListBucketResult>"""
)


def _serve(calls):
    replies: dict[str | tuple[str, str], Answer] = {
        ("expired-marker-s3-key", NEXT): (
            400,
            b"<Error><Code>ExpiredToken</Code><Message>response-marker</Message></Error>",
            {},
        ),
        LIST: (200, FIRST.encode(), {}),
        NEXT: (200, LAST.encode(), {}),
        GET: (200, BODY, {"ETag": '"abc-2"'}),
    }

    class Handler(JsonHandler):
        def do_POST(self):
            self.read_body()
            if self.path == "/fake/request_log":
                paths = [path for path, _ in calls]
                calls.clear()
                return self.send_json(200, {"result": paths})
            assert self.path == "/fake/replace"
            replies[GET] = (200, b"x" * len(BODY), {"ETag": '"abc-2"'})
            self.send_json(200, {"result": True})

        def do_GET(self):
            calls.append((self.path, self.headers))
            key = self.headers["Authorization"].split("Credential=")[1].split("/")[0]
            self.send_json(*replies.get((key, self.path), replies.get(self.path, (404, b"", {}))))

    return Serving(Handler), replies


@pytest.fixture
def s3(monkeypatch):
    for name in ("KEY", "SECRET", "TOKEN"):
        monkeypatch.setenv("FYRR_TEST_S3_" + name, "synthetic-" + name)
    calls: list[tuple[str, HTTPMessage]] = []
    server, replies = _serve(calls)
    with server:
        settings = {**SETTINGS, "api_endpoint": server.endpoint}

        def run(kind="content", *, documents=False):
            return testkit.run_sync(
                "s3",
                kind,
                settings=settings,
                scope={**SCOPE, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, replies, calls, settings


def _fixed(settings, known, readers=("grp:testkit",), *, full=False, documents=False, **limits):
    source = dict(
        source_id="docs",
        provider="s3",
        settings=settings,
        scope={**SCOPE, "include_documents": documents},
        permissions="fixed",
        full=full,
        readers=readers,
        limits={**asdict(testkit.DEFAULT_LIMITS), **limits},
    )
    pages = iter([list(known.items())])
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(pages, []))
    )


def test_signed_scan(s3, monkeypatch):
    run, replies, calls, settings = s3
    [change] = run()["changes"]
    assert [path for path, _ in calls] == [LIST, NEXT, GET]
    for path, headers in calls:
        auth = headers["Authorization"]
        assert auth.startswith("AWS4-HMAC-SHA256 Credential=synthetic-KEY/")
        assert "/eu-central-1/s3/aws4_request" in auth
        assert headers["X-Amz-Security-Token"] == "synthetic-TOKEN"
        assert "synthetic-SECRET" not in str(headers)
        if path == GET:
            assert headers["If-Match"] == '"abc-2"' and "if-match" in auth
    uri = "s3:/" + GET
    assert change["root_id"] == "s3:" + hashlib.sha256(uri.encode()).hexdigest()
    assert change["readers"] == ["grp:testkit"]
    assert change["metadata"]["source_uri"] == uri
    assert change["sections"] == [{"text": "Úvod #?%.MD\n\nŽluťoučký 🦊"}]
    calls.clear()
    listing = run("reconcile")
    assert [path for path, _ in calls] == [LIST, NEXT, GET, LIST, NEXT]
    assert listing["complete"] and listing["root_ids"] == [change["root_id"]]

    known = {change["root_id"]: change["source_revision"]}
    calls.clear()
    assert not list(_fixed(settings, known).content(None))
    assert [path for path, _ in calls] == [LIST, NEXT]
    calls.clear()
    assert not list(_fixed(settings, known, full=True).content(None))
    assert [path for path, _ in calls] == [LIST, NEXT, GET]
    replies[GET] = (200, b"x" * len(BODY), {"ETag": '"abc-2"'})
    [row] = next(_fixed(settings, known, full=True).content(None)).changes.to_pylist()
    assert row["source_revision"] != change["source_revision"]
    replies[GET] = (200, b" " * len(BODY), {"ETag": '"abc-2"'})
    calls.clear()
    [removed] = next(_fixed(settings, known, full=True).content(None)).changes.to_pylist()
    assert removed["op"] == "delete" and removed["root_id"] == change["root_id"]
    assert [path for path, _ in calls] == [LIST, NEXT, GET] * 2
    replies[GET] = (200, BODY, {"ETag": '"abc-2"'})
    for field in ("document_max_bytes", "max_bytes"):
        limits = {field: getattr(testkit.DEFAULT_LIMITS, field) - 1}
        calls.clear()
        [row] = next(_fixed(settings, known, **limits).content(None)).changes.to_pylist()
        assert row["source_revision"] != change["source_revision"]
        assert [path for path, _ in calls] == [LIST, NEXT, GET]

    # A bad size in the listing cannot turn an indexed object into a deletion.
    empty = LAST.replace(f"<Size>{len(BODY)}", "<Size>0")
    replies[NEXT] = (200, empty.encode(), {})
    with pytest.raises(ValueError, match="s3_object_changed"):
        list(_fixed(settings, known).content(None))

    replies[NEXT] = (200, LAST.encode(), {})
    for readers, version in (
        (("grp:other",), _snapshot.EXTRACTION_VERSION),
        (("grp:testkit",), "next"),
    ):
        monkeypatch.setattr(_snapshot, "EXTRACTION_VERSION", version)
        calls.clear()
        [row] = next(_fixed(settings, known, readers).content(None)).changes.to_pylist()
        assert row["source_revision"] != change["source_revision"]
        assert row["readers"] == list(readers)
        assert [path for path, _ in calls] == [LIST, NEXT, GET]

    replies[NEXT] = (200, LAST.replace(".MD", ".txt").encode(), {})
    replies[GET.replace(".MD", ".txt")] = replies.pop(GET)
    [moved] = run()["changes"]
    assert moved["root_id"] != change["root_id"]
    assert moved["metadata"]["source_uri"] == uri.replace(".MD", ".txt")


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("example", "elsewhere"),
        ("Team +/", "Team -/"),
        ("KeyCount>1", "KeyCount>0"),
        ("Team +/sub", "Team +/../private"),
        ("Team +/sub", "Team +/%2e%2e"),
        ("Team +/sub", "Team +extra/sub"),
        ("Team +/sub", "Team +/a"),
        ("<Contents>", "<Error/><Contents>"),
        ("<Contents>", '<NextContinuationToken xmlns="">hidden</NextContinuationToken><Contents>'),
        ("<Contents>", "<EncodingType>url</EncodingType><Contents>"),
        ("<Contents>", "<x>" * 64 + "</x>" * 64 + "<Contents>"),
        ("<Key>", "<Key>Team +/a.txt</Key><Key>"),
        ('"abc-2"', "*"),
        ("<Size>", "<Size>-"),
        ("c+/=", "wrong"),
        ("false", "true"),
        (
            "false</IsTruncated>",
            "true</IsTruncated><NextContinuationToken>c+/=</NextContinuationToken>",
        ),
        ("<Contents>", "<CommonPrefixes/><Contents>"),
        ("<Contents>", '<Contents xmlns="">'),
        ("<ListBucketResult", "<!DOCTYPE ListBucketResult><ListBucketResult"),
        ("</ListBucketResult>", ""),
    ],
)
def test_incomplete_listing(s3, old, new):
    run, replies, calls, _ = s3
    replies[NEXT] = (200, LAST.replace(old, new).encode(), {})
    with pytest.raises(ValueError, match=r"^s3_"):
        run("reconcile")
    assert [path for path, _ in calls] == [LIST, NEXT]


@pytest.mark.parametrize(
    "reply",
    [
        (200, BODY, {"ETag": '"other"'}),
        (200, BODY[:-1], {"ETag": '"abc-2"'}),
        (200, BODY, {"ETag": '"abc-2"', "Content-Range": "bytes 0-17/30"}),
        (200, BODY, {"ETag": '"abc-2"', "Content-Encoding": "gzip"}),
        (206, BODY, {"ETag": '"abc-2"'}),
        (412, b"", {}),
        (302, b"", {"Location": "/other"}),
    ],
)
def test_incomplete_download(s3, reply):
    run, replies, calls, _ = s3
    replies[GET] = reply
    with pytest.raises(ValueError, match=r"^(s3_object_changed|s3_partial_response|http_failure)$"):
        run("reconcile")
    assert [path for path, _ in calls] == [LIST, NEXT, GET]


def test_quarantine(s3):
    _, replies, calls, settings = s3
    replies[GET] = (200, b"\xff" * len(BODY), {"ETag": '"abc-2"'})
    invalid = only_quarantined("s3", settings, SCOPE)
    assert invalid["sections"] == [{"text": "\0"}]
    large = LAST.replace(
        f"<Size>{len(BODY)}", f"<Size>{testkit.DEFAULT_LIMITS.document_max_bytes + 1}"
    )
    replies[NEXT] = (200, large.encode(), {})
    calls.clear()
    oversized = only_quarantined("s3", settings, SCOPE)
    assert oversized["sections"] == invalid["sections"]
    assert oversized["root_id"] == invalid["root_id"]
    assert [path for path, _ in calls] == [LIST, NEXT]


ROLE = {
    "role_arn": "arn:aws:iam::123456789012:role/team/read",
    "access_key_id": SETTINGS["access_key_id"],
    "secret_access_key": SETTINGS["secret_access_key"],
    "external_id": {"env": "FYRR_TEST_S3_TOKEN"},
}
LOGIN = {"role": ROLE, "region": "eu-central-1"}
STS = """<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<AssumeRoleResult><Credentials><AccessKeyId>issued-{n}</AccessKeyId>
<SecretAccessKey>marker-secret</SecretAccessKey><SessionToken>marker-{n}</SessionToken>
<Expiration>{expires}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>"""


@pytest.fixture
def aws(s3, monkeypatch):
    _, replies, _, _ = s3
    calls = []
    issued = []
    clock = {"now": 1_900_000_000, "advance": 0}
    monkeypatch.setattr("time.time", lambda: clock["now"])
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: pytest.fail(".netrc"))
    session = _http.session

    def answer(request):
        auth = request.headers["Authorization"]
        assert "Cookie" not in request.headers and "synthetic-SECRET" not in auth
        if request.method == "POST":
            assert request.url == "https://sts.eu-central-1.amazonaws.com/"
            assert auth.startswith("AWS4-HMAC-SHA256 Credential=synthetic-KEY/")
            assert "/eu-central-1/sts/aws4_request" in auth
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert "X-Amz-Security-Token" not in request.headers
            assert parse_qs(request.body) == {
                "Action": ["AssumeRole"],
                "Version": ["2011-06-15"],
                "RoleArn": [ROLE["role_arn"]],
                "RoleSessionName": ["fyrr-s3"],
                "ExternalId": ["synthetic-TOKEN"],
            }
            issued.append(len(calls))
            expires = (
                datetime.fromtimestamp(clock["now"] + 100, UTC).isoformat().replace("+00:00", "Z")
            )
            reply = STS.format(n=len(issued), expires=expires).encode()
            return replies.get("sts", (200, reply, {"Set-Cookie": "session=marker"}))
        assert request.url.startswith("https://s3.eu-central-1.amazonaws.com/")
        path = request.path_url
        key = auth.split("Credential=")[1].split("/")[0]
        if key.startswith("issued-"):
            assert key == f"issued-{len(issued)}"
            assert request.headers["X-Amz-Security-Token"] == f"marker-{len(issued)}"
        else:
            assert "X-Amz-Security-Token" not in request.headers
        if path == GET:
            assert request.headers["If-Match"] == '"abc-2"' and "if-match" in auth
        clock["now"] += clock["advance"]
        calls.append((key, path))
        return replies.get((key, path), replies[path])

    def opened(headers=None):
        client = session(headers)
        client.mount("https://", WorldAdapter(answer))
        return client

    monkeypatch.setattr(_http, "session", opened)
    return replies, calls, issued, clock


def test_assume_role(aws):
    replies, calls, issued, clock = aws
    expired = b"<Error><Code>ExpiredToken</Code></Error>"
    replies["issued-1", NEXT] = (400, expired, {})
    replies["issued-2", GET] = (403, expired, {})
    [batch] = _fixed(LOGIN, {}).content(None)
    assert issued == [0, 2, 4]
    assert [path for _, path in calls] == [LIST, NEXT, NEXT, GET, GET]
    assert "marker" not in repr((batch.cursor, batch.changes.to_pylist()))
    calls.clear()
    issued.clear()
    del replies["issued-1", NEXT], replies["issued-2", GET]
    clock["advance"] = 91  # Enter the renewal window with nine seconds left.
    [batch] = _fixed(LOGIN, {}).content(None)
    assert issued == [0, 1, 2] and len(calls) == 3
    clock["advance"] = 0
    for path, code in (
        (NEXT, "ExpiredToken"),
        (GET, "TokenRefreshRequired"),
        (GET, "InvalidToken"),
    ):
        calls.clear()
        issued.clear()
        good = replies[path]
        replies[path] = (403, f"<Error><Code>{code}</Code></Error>".encode(), {})
        with pytest.raises(ValueError, match=r"^s3_credentials_refused$"):
            list(_fixed(LOGIN, {}).content(None))
        assert issued == [0, len(calls) - 1] and [p for _, p in calls[-2:]] == [path, path]
        replies[path] = good


def test_role_profiles(aws, monkeypatch):
    replies, calls, issued, _ = aws
    profiles = []
    for user in ("alice", "bob"):
        key, secret = user.upper(), user.upper() + "_SECRET"
        monkeypatch.setenv(key, user)
        monkeypatch.setenv(secret, user + "-secret")
        profiles.append(
            dict(user_id=user, access_key_id={"env": key}, secret_access_key={"env": secret})
        )

    def access():
        settings = dict(LOGIN, profiles=profiles)
        result = testkit.run_sync(
            "s3", "permissions", settings=settings, scope=SCOPE, permissions="sync"
        )
        return result.documents[0]["body"]["documents"]

    for code in ("ExpiredToken", "SignatureDoesNotMatch", "InvalidAccessKeyId"):
        replies["alice", GET] = (403, f"<Error><Code>{code}</Code></Error>".encode(), {})
        [grant] = access()
        assert grant["readers"] == ["usr:profile:testkit-source:bob"]
        assert len(issued) == 1 and ("alice", GET) in calls and ("bob", GET) in calls
        issued.clear()
    monkeypatch.setenv("ALICE", "synthetic-TOKEN")
    with pytest.raises(ConfigError, match="dedicated"):
        access()
    assert not issued


def test_sts_failure(aws):
    replies, calls, issued, _ = aws
    valid = STS.format(n=1, expires="2030-03-17T17:48:20Z")
    for body in (
        "",
        "<!DOCTYPE x>" + valid,
        valid + " " * 65536,
        valid.replace("issued-1", ""),
        valid.replace("marker-secret", " "),
        valid.replace("marker-1", ""),
        valid.replace("<Expiration>", "<SessionToken>x</SessionToken><Expiration>"),
        valid.replace("Expiration", "Missing"),
        valid.replace("Z", "+01:00"),
        valid.replace("2030", "2000"),
        valid.replace("2030", "9999"),
        valid.replace("03-17", "02-31"),
        valid.replace("<Credentials>", "<Credentials/><Credentials>"),
    ):
        replies["sts"] = (200, body.encode(), {})
        with pytest.raises(ValueError, match=r"^s3_credentials_invalid$"):
            list(_fixed(LOGIN, {}).content(None))
    for status in (400, 403, 307):
        issued.clear()
        replies["sts"] = (status, b"marker-secret", {"Location": "https://other.example/"})
        code = "http_failure" if status == 307 else "s3_credentials_refused"
        with pytest.raises(ValueError, match=f"^{code}$"):
            list(_fixed(LOGIN, {}).content(None))
        assert issued == [0]
    assert not calls


def test_scope_and_origin():
    profile = dict(
        user_id="a", access_key_id=ROLE["external_id"], secret_access_key={"env": "OTHER"}
    )
    for invalid in (
        {},
        dict(SETTINGS, role=ROLE),
        dict(LOGIN, session_token=SETTINGS["session_token"]),
        dict(LOGIN, api_endpoint="https://other.example"),
        dict(role=dict(ROLE, role_arn="arn:aws:iam::123456789012:user/read")),
        dict(role=dict(ROLE, session_name="bad name")),
        dict(LOGIN, profiles=[profile]),
    ):
        with pytest.raises(ConfigError):
            Settings.parse(invalid)
    role = Settings.parse(LOGIN).role
    assert role and role.session_name == "fyrr-s3"
    assert Settings.parse(SETTINGS).api_endpoint == "https://s3.eu-central-1.amazonaws.com"
    for prefix in ("", "/", "/team/", "team//", "team/../", ".", " ", "team\\"):
        with pytest.raises(ConfigError, match="prefix"):
            Scope.parse({**SCOPE, "prefix": prefix})
    with pytest.raises(ConfigError, match="bucket"):
        Scope.parse({**SCOPE, "bucket": "example/other"})
    with pytest.raises(ConfigError, match="region"):
        Settings.parse({**SETTINGS, "region": "example.com/path"})

    for origin in ("https://user@example.com", "https://example.com/path", "https://host\n"):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({**SETTINGS, "api_endpoint": origin})


def test_mixed_files(s3, monkeypatch):
    run, replies, calls, settings = s3
    before, after = ("/example/Team%20%2B/" + name for name in ("a.txt", "z.txt"))
    replies[before] = replies[after] = replies[GET]
    item = LAST[LAST.index("<Contents>") : LAST.index("</ListBucketResult>")]
    entries = "".join(
        item.replace("sub/Úvod #?%.MD", name)
        for name in ("a.txt", "bad/../x.md", "sub/Úvod #?%.MD", "z.txt")
    )
    page = (
        START.replace("KeyCount>1", "KeyCount>4")
        + "<IsTruncated>false</IsTruncated>"
        + entries
        + "</ListBucketResult>"
    )
    replies[LIST] = (200, page.encode(), {})
    good = replies[GET]
    replies[GET] = (412, b"", {})
    check_quarantine(
        "s3",
        settings,
        SCOPE,
        calls,
        [LIST, before, GET, after],
        lambda: replies.update({GET: good}),
        lambda: replies.update({GET: (412, b"", {})}),
    )
    replies[GET] = (403, b"<Error><Code>AccessDenied</Code></Error>", {})
    first, _, failed, _ = run()["changes"]
    assert failed["sections"] == [{"text": "\0"}]
    replies[after] = replies[GET]
    for full, blank in ((True, b" " * len(BODY)), (False, b" "), (False, b"")):
        known = {first["root_id"]: first["source_revision"]}
        resized = page.replace(f"<Size>{len(BODY)}", f"<Size>{len(blank)}", 1)
        replies[LIST] = (200, resized.encode(), {})
        replies[before] = (200, blank, good[2])
        batches = list(_fixed(settings, known, full=full).content(None))
        *others, removed = [row for batch in batches for row in batch.changes.to_pylist()]
        assert removed["op"] == "delete" and removed["root_id"] == first["root_id"]
        assert len(others) == 3 and all(row["sections"][0]["text"] == "\0" for row in others)
        calls.clear()
        [again] = _fixed(settings, {}).content(batches[-1].cursor)
        assert again.changes.to_pylist() == others
        assert sum(path == before for path, _ in calls) == 1
    replies[before] = replies[GET]
    with pytest.raises(ValueError, match="http_failure"):
        run()
    replies[after] = good
    calls.clear()
    run()
    assert [path for path, _ in calls] == [LIST, GET, after]
    for path, code in (
        (GET, ""),
        (LIST, "AccessDenied"),
        (GET, "InvalidAccessKeyId"),
        (LIST, "ExpiredToken"),
        (LIST, "InvalidClientTokenId"),
        (GET, "ExpiredTokenException"),
    ):
        good = replies[path]
        replies[path] = (403, f"<Error><Code>{code}</Code></Error>".encode() if code else b"", {})
        failure = "http_failure" if code in ("", "AccessDenied") else "s3_credentials_refused"
        with pytest.raises(ValueError, match=failure):
            run()
        replies[path] = good
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    for status in (429, 500, 503):
        replies[GET] = (status, b"<Error><Code>ExpiredToken</Code></Error>", {})
        with pytest.raises(ValueError, match="http_failure"):
            run()


@pytest.mark.parametrize("interrupted_full", [True, False])
def test_failed_downloads_do_not_block_new_files(s3, interrupted_full):
    run, replies, calls, settings = s3
    base = "/example/Team%20%2B/"
    blocked = [f"b{i:02}.txt" for i in range(25)]
    names = ["a.txt", *blocked]
    good = replies[GET]
    replies.update(dict.fromkeys((base + name for name in names), good))

    def listing():
        item = LAST[LAST.index("<Contents>") : LAST.index("</ListBucketResult>")]
        page = START.replace("KeyCount>1", f"KeyCount>{len(names)}")
        page += "<IsTruncated>false</IsTruncated>"
        page += "".join(item.replace("sub/Úvod #?%.MD", name) for name in names)
        replies[LIST] = (200, (page + "</ListBucketResult>").encode(), {})

    listing()
    known = {row["root_id"]: row["source_revision"] for row in run()["changes"]}
    cursor = None

    def sync(*, full=False):
        nonlocal cursor
        calls.clear()
        changes = []
        for batch in _fixed(settings, known, full=full).content(None if full else cursor):
            cursor = batch.cursor
            changes.extend(batch.changes.to_pylist())
        return changes

    if not interrupted_full:
        replies.update(dict.fromkeys((base + name for name in blocked), (412, b"", {})))
        assert len(sync(full=True)) == len(blocked)
    else:
        # Publish one changed row before the full scan stops.
        replies[base + "a.txt"] = (200, b"x" * len(BODY), good[2])
    error: Answer = (400, b"<Error><Code>KMS.DisabledException</Code></Error>", {})
    replies.update(dict.fromkeys((base + name for name in blocked), error))
    with pytest.raises(ValueError, match="http_failure"):
        sync(full=interrupted_full)
    assert cursor is not None
    names.append("z.txt")
    replies[base + "z.txt"] = good
    listing()
    [added] = sync()
    assert added["source_uri"].endswith("/z.txt")
    assert [path for path, _ in calls] == [LIST, base + "z.txt"]


def test_documents(s3, monkeypatch):
    run, replies, calls, settings = s3
    scan, manual = pdf(scan=True), pdf()
    page = (
        FIRST.replace("KeyCount>1", "KeyCount>2")
        .replace("Size>0", f"Size>{len(scan)}")
        .replace(
            "</ListBucketResult>",
            f"<Contents><Key>Team +/slides.pdf</Key><Size>{len(manual)}</Size>"
            '<ETag>"t"</ETag></Contents></ListBucketResult>',
        )
    )
    replies[LIST] = (200, page.encode(), {})
    replies["/example/Team%20%2B/skip.pdf"] = (200, scan, {"ETag": '"other"'})
    replies["/example/Team%20%2B/slides.pdf"] = (200, manual, {"ETag": '"t"'})
    files = _fixed(settings, {}, documents=True)
    [batch] = files.content(None)
    assert batch.changes.num_rows == 2
    assert files._without_text() == 1
    listing = _fixed(settings, {}, documents=True)
    [part] = listing.listing(None)
    assert len(part.root_ids) == 2
    assert listing._without_text() == 1

    for suffix, data, expected in (
        ("PDF", pdf(), "Document number 42"),
        ("docx", word("Příliš"), "Příliš"),
        ("docx", word(""), None),
        ("docx", b"bad", "\0"),
    ):
        path = "/example/Team%20%2B/skip." + suffix
        page = FIRST.replace("skip.pdf", "skip." + suffix).replace(
            "Size>0", "Size>" + str(len(data))
        )
        replies[LIST] = (200, page.encode(), {})
        replies[path] = (200, data, {"ETag": '"other"'})
        calls.clear()
        [plain] = run()["changes"]
        assert path not in [url for url, _ in calls]
        *changes, tail = run(documents=True)["changes"]
        assert tail == plain
        if expected is None:
            assert not changes
        else:
            [change] = changes
            assert change["sections"][0]["text"].endswith(expected)
    monkeypatch.setattr(sys, "executable", "/bin/false")
    with pytest.raises(RuntimeError, match="document_worker_failed"):
        run(documents=True)


def test_subtitles(s3):
    run, replies, _, _ = s3
    page = FIRST.replace("skip.pdf", "skip.vtt").replace("Size>0", f"Size>{len(TALK)}")
    replies[LIST] = (200, page.encode(), {})
    replies["/example/Team%20%2B/skip.vtt"] = (200, TALK, {"ETag": '"other"'})
    change, _ = run()["changes"]
    assert change["sections"] == talk_sections("skip.vtt")


def test_reader_revisions(s3, monkeypatch):
    _, replies, calls, settings = s3
    profiles = []

    def add_profile(user):
        env = "TEST_S3_" + user.upper()
        monkeypatch.setenv(env, user)
        monkeypatch.setenv(env + "_SECRET", user + "-secret")
        profiles.append(
            dict(
                user_id=user, access_key_id={"env": env}, secret_access_key={"env": env + "_SECRET"}
            )
        )

    add_profile("alice")
    add_profile("bob")
    source = dict(
        source_id="docs",
        provider="s3",
        permissions="sync",
        settings=dict(settings, profiles=profiles),
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    # Each account lists two pages and can have a different view of the second.
    replies[LIST] = (
        200,
        FIRST.replace("skip.pdf", "skip.txt").replace("Size>0", "Size>1").encode(),
        {},
    )
    replies["/example/Team%20%2B/skip.txt"] = (200, b"x", {"ETag": '"other"'})

    def view(account, version):
        page = LAST.replace("abc-2", version)
        replies[account, NEXT] = (200, page.encode() if version != "broken" else b"", {})
        replies[account, GET] = (200, BODY, {"ETag": f'"{version}"'})

    revisions = {}
    primary = "synthetic-KEY"
    for version in ("old", "new"):
        view(primary, version)
        rows = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        revisions[version] = {row["root_id"]: row["source_revision"] for row in rows}
    one, two = revisions["old"]
    assert revisions["old"][two] != revisions["new"][two]

    def scan(indexed):
        known = revisions[indexed]
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    # Permissions can run before the first content sync after an upgrade.
    archived: Answer = (403, b"<Error><Code>InvalidObjectState</Code></Error>", {})
    legacy = "da9f4fecabb5ed29407ac87152fbf5f321d13342638f55f300b81156d45800b5"
    revisions["legacy"] = {two: legacy}
    view(primary, "abc-2")
    [grant] = next(scan("legacy").permissions(None)).documents
    assert len(grant.readers) == 2 and grant.permission_revision.startswith(
        f"fyrr:proof:v1:{legacy}:"
    )
    replies[primary, GET] = (412, b"", {})
    with pytest.raises(ValueError, match="s3_object_changed"):
        next(scan("legacy").permissions(None))
    replies[primary, GET] = archived
    assert not next(scan("legacy").permissions(None)).documents[0].readers
    view(primary, "new")
    assert not next(scan("legacy").permissions(None)).documents[0].readers
    del revisions["legacy"]

    view("alice", "new")
    view("bob", "new")
    calls.clear()
    [batch] = scan("new").permissions(None)
    assert len(batch.documents) == 2
    assert sum(path in (LIST, NEXT) for path, _ in calls) == 12
    assert len(calls) == 12 + 8  # Two passes, only the two profiles download.
    with monkeypatch.context() as patch:
        patch.setitem(source, "related_cursors", ["verify-all-files"])
        for account in (primary, "alice", "bob"):
            patch.setitem(replies, (account, GET), (401, b"", {}))
        with pytest.raises(ValueError, match="http_failure"):
            next(scan("new").permissions(None))
    replies["alice", GET] = (403, b"", {})
    assert all(
        grant.readers == ("usr:profile:docs:bob",)
        for grant in next(scan("new").permissions(None)).documents
    )
    calls.clear()
    [row] = next(scan("old").content(None)).changes.to_pylist()
    assert row["root_id"] == two
    assert [path for path, _ in calls] == [LIST, NEXT, GET]

    view("alice", "new")
    with monkeypatch.context() as patch:
        # The primary lists both pages. A profile exhausts the budget on its second GET.
        patch.setattr(_http, "MAX_PAGES", 3)
        with pytest.raises(ValueError, match="request_limit"):
            next(scan("new").permissions(None))
    with monkeypatch.context() as patch:
        patch.setattr(_http.time, "sleep", lambda wait: None)
        for status, headers, error in (
            (500, {}, "transient_failure"),
            (408, {}, "transport_failure"),
            (429, {}, "rate_header_invalid"),
            (429, {"Retry-After": "0"}, "rate_limited"),
        ):
            replies["alice", GET] = (status, b"", headers)
            with pytest.raises(ValueError, match=error):
                next(scan("new").permissions(None))
    for status in (409, 412, 423):
        replies["alice", GET] = (status, b"", {})
        with pytest.raises(ValueError, match="s3_object_changed"):
            next(scan("new").permissions(None))

    # The second object moves to archive without a new ETag. Bob loses the first.
    for account in (primary, "alice", "bob"):
        replies[account, GET] = archived
    replies["bob", LIST] = (200, FIRST.encode(), {})
    calls.clear()
    assert not list(scan("new").content(None))
    assert [path for path, _ in calls] == [LIST, NEXT]
    [batch] = scan("new").permissions(None)
    assert {d.root_id: d.readers for d in batch.documents} == {
        one: ("usr:profile:docs:alice",),
        two: (),
    }
    assert [user.id for user in next(scan("new").members(None)).users] == ["profile:docs:alice"]

    del replies["bob", LIST]
    for account in (primary, "bob"):
        view(account, "new")
    [batch] = scan("new").permissions(None)
    assert {d.root_id: d.readers for d in batch.documents} == {
        one: ("usr:profile:docs:alice", "usr:profile:docs:bob"),
        two: ("usr:profile:docs:bob",),
    }
    view("alice", "new")
    replies["alice", NEXT] = archived
    with pytest.raises(ValueError, match="s3_object_changed"):
        next(scan("new").permissions(None))
    incomplete = LAST.replace(f"<Size>{len(BODY)}</Size>", "")
    replies["alice", NEXT] = (200, incomplete.encode(), {})
    with pytest.raises(ValueError, match="s3_page_invalid"):
        next(scan("new").permissions(None))
    view("alice", "broken")
    with pytest.raises(ValueError, match="s3_xml_invalid"):
        next(scan("new").members(None))

    view("bob", "old")
    for indexed, current, alice in product(revisions, revisions, revisions):
        view(primary, current)
        view("alice", alice)
        [batch] = scan(indexed).permissions(None)
        assert [grant.root_id for grant in batch.documents] == sorted((one, two))
        for grant in batch.documents:
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, version in (("alice", alice), ("bob", "old"))
                if grant.root_id == one or indexed == current == version
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[indexed][grant.root_id]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)
    replies["alice", NEXT] = (403, b"", {})
    assert [user.id for user in next(scan("new").members(None)).users] == ["profile:docs:bob"]
    for _, headers in calls:
        is_primary = "Credential=synthetic-KEY/" in headers["Authorization"]
        assert ("X-Amz-Security-Token" in headers) == is_primary
    # An expired session must not block another profile's revocation.
    monkeypatch.setenv("TEST_S3_BOB_SESSION", "expired")
    profiles[1]["session_token"] = {"env": "TEST_S3_BOB_SESSION"}
    add_profile("carol")
    for account in ("alice", "bob", "carol"):
        view(account, "new")
    assert all(len(grant.readers) == 3 for grant in next(scan("new").permissions(None)).documents)
    replies["bob", LIST] = (400, b"<Error><Code>ExpiredToken</Code></Error>", {})
    replies["carol", GET] = (403, b"", {})
    [batch] = scan("new").permissions(None)
    assert [grant.readers for grant in batch.documents] == [("usr:profile:docs:alice",)] * 2

    view(primary, "broken")
    with pytest.raises(ValueError, match="s3_xml_invalid"):
        next(scan("new").permissions(None))
    calls.clear()
    monkeypatch.setenv("TEST_S3_ALICE", "synthetic-KEY")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan("new").permissions(None))
    profiles[0]["secret_access_key"] = SETTINGS["secret_access_key"]
    with pytest.raises(ConfigError, match="dedicated credentials"):
        scan("new")
    profiles[0]["user_id"] = "bob"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan("new")
    assert not calls


@pytest.mark.parametrize("full", [False, True])
def test_resume_past_request_limit(s3, monkeypatch, full):
    *_, settings = s3
    if full:
        monkeypatch.setattr(_http, "MAX_PAGES", 3)
    count = _http.MAX_PAGES + 1
    reads = []
    lists = []

    def answer(request):
        url = urlsplit(request.url)
        if not url.query:
            reads.append(url.path)
            return 200, b"x", {"ETag": '"v"'}
        start = int(parse_qs(url.query).get("continuation-token", ["0"])[0])
        lists.append(start)
        end = min(start + 1000, count)
        page = START.replace("KeyCount>1", f"KeyCount>{end - start}")
        if start:
            page += f"<ContinuationToken>{start}</ContinuationToken>"
        if end < count:
            page += "<IsTruncated>true</IsTruncated>"
            page += f"<NextContinuationToken>{end}</NextContinuationToken>"
        else:
            page += "<IsTruncated>false</IsTruncated>"
        page += "".join(
            f'<Contents><Key>Team +/{n:05}.txt</Key><Size>1</Size><ETag>"v"</ETag></Contents>'
            for n in range(start, end)
        )
        return 200, (page + "</ListBucketResult>").encode(), {}

    session = _http.session()
    session.mount(settings["api_endpoint"], WorldAdapter(answer))
    monkeypatch.setattr(_http, "session", lambda headers: session)
    # One slow download must reach the writer even before the batch fills.
    monkeypatch.setattr(_snapshot, "monotonic", lambda: 61 if reads else 0)
    known: dict[str, str] = {}
    cursor = None

    def sync(*, full=False):
        nonlocal cursor
        for batch in _fixed(settings, known, full=full).content(cursor):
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
        sync(full=full)
    assert len(lists) + len(reads) == _http.MAX_PAGES
    assert len(known) == len(reads)
    sync()
    assert len(known) == len(set(reads)) == len(reads) == count


if __name__ == "__main__":
    # A two-page bucket for scripts/diff-vs-main.
    import json

    with _serve([])[0] as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
