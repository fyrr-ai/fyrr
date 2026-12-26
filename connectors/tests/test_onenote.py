"""OneNote section snapshots via authenticated loopback Graph and Arrow."""

from dataclasses import asdict

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.onenote.config import Scope

OWNER = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
LIST = f"/v1.0/users/{OWNER}/onenote/sections/1-abc%212/pages"
PAGE = f"/v1.0/users/{OWNER}/onenote/pages/1-def%216"
EXPAND = "?%24expand=parentSection"
ROW = {
    "id": "1-def!6",
    "title": "Čtení",
    "lastModifiedDateTime": "2026-03-01T10:00:00Z",
    "parentSection": {"id": "1-abc!2"},
}
HTML = (
    '<html><head><!-- <body> -->\n<title>Čtení</title></head><body title="x > y">'
    '<p>Se<b>šit</b> &amp; 東京 🦊</p><img src="https://other.invalid/image" />'
    '<script>hidden</script><object data="https://other.invalid/file"></object><div>Další</div></body></html>'
).encode()


@pytest.fixture
def graph(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_ONENOTE", "synthetic")
    calls = []
    continuation = LIST + "?$skiptoken=a%2Bb"
    replies: dict = {
        PAGE + EXPAND: (ROW, {}),
    }

    class Handler(JsonHandler):
        def do_GET(self):
            calls.append(self.path)
            if self.headers.get("Authorization") == "Bearer reader":
                if self.path.startswith("/v1.0/me?"):
                    return self.send_json(200, {"id": OTHER, "accountEnabled": True})
            elif self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(401, {})
            if self.path not in replies:
                return self.send_json(404, {})
            body, headers = replies[self.path]
            if isinstance(body, int):
                return self.send_json(body, {}, headers)
            if not isinstance(body, bytes):
                return self.send_json(200, body, headers)
            self.send_response_only(302 if "Location" in headers else 200)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with Serving(Handler) as server:
        # Make every embedded resource observable without contacting another host.
        url = server.endpoint + "/resource"
        replies[PAGE + "/content"] = (
            HTML.replace(b"https://other.invalid", url.encode()),
            {"Content-Type": "text/html; charset=utf-8"},
        )
        replies[continuation] = ({"value": [ROW | {"contentUrl": url}]}, {})
        replies[LIST + EXPAND] = (
            {"value": [], "@odata.nextLink": server.endpoint + continuation},
            {},
        )

        def run(kind="reconcile", owner=OWNER):
            return testkit.run_sync(
                "onenote",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_TEST_ONENOTE"},
                },
                scope={"owner_id": owner, "section_id": "1-abc!2"},
            ).documents[-1]["body"]

        yield run, replies, calls, server.endpoint


def test_section_pages(graph):
    run, replies, calls, origin = graph
    [page] = run("content")["changes"]
    assert calls == [LIST + EXPAND, LIST + "?$skiptoken=a%2Bb", PAGE + "/content", PAGE + EXPAND]
    assert page["root_id"] == f"onenote:page:{OWNER}:1-def!6"
    assert page["readers"] == ["grp:testkit"]
    assert page["metadata"] == {
        "source_type": "onenote-page",
        "source_uri": origin + PAGE,
        "title": "Čtení",
        "project": "1-abc!2",
        "updated_at": ROW["lastModifiedDateTime"],
        "labels": [],
    }
    assert page["sections"] == [{"text": "Čtení\n\nSešit & 東京 🦊\nDalší"}]
    other_list = LIST.replace(OWNER, OTHER)
    other_page = PAGE.replace(OWNER, OTHER)
    replies[other_list + EXPAND] = ({"value": [ROW]}, {})
    for suffix in ("/content", EXPAND):
        replies[other_page + suffix] = replies[PAGE + suffix]
    [other] = run("content", OTHER)["changes"]
    assert other["root_id"] != page["root_id"]
    assert other["source_revision"] != page["source_revision"]
    body, headers = replies[PAGE + "/content"]
    replies[PAGE + "/content"] = (body.replace(b"Se", b"Re"), headers)
    [edited] = run("content")["changes"]
    assert edited["root_id"] == page["root_id"]
    assert edited["source_revision"] != page["source_revision"]
    listing = run()
    assert listing["complete"] and listing["root_ids"] == [page["root_id"]]
    replies[LIST + EXPAND] = ({"value": [], "@odata.nextLink": origin + other_list + EXPAND}, {})
    with pytest.raises(ValueError, match="graph_next_link_invalid"):
        run()
    assert calls[-1] == LIST + EXPAND
    long_id = "a" * 480
    long_page = PAGE.rsplit("/", 1)[0] + "/" + long_id
    replies[LIST + EXPAND] = ({"value": [ROW | {"id": long_id}]}, {})
    replies[long_page + EXPAND] = (ROW | {"id": long_id}, {})
    replies[long_page + "/content"] = (body, headers)
    [long] = run("content")["changes"]
    assert long["root_id"].startswith(f"onenote:page:{OWNER}:sha256:")
    replies[LIST + EXPAND] = ({"value": []}, {})
    assert run()["root_ids"] == []


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"id": "1-other"}, "page_changed"),
        ({"lastModifiedDateTime": "2026-03-01T11:00:00Z"}, "page_changed"),
        ({"title": "Edited"}, "page_changed"),
        ({"parentSection": {"id": "other"}}, "page_invalid"),
        ({"lastModifiedDateTime": "2026-03-01"}, "page_invalid"),
    ],
)
def test_refuse_stale_or_moved_page(graph, change, error):
    run, replies, _, _ = graph
    replies[PAGE + EXPAND] = (ROW | change, {})
    with pytest.raises(ValueError, match=f"^onenote_{error}$"):
        run()


def test_refuse_unsafe_ids_before_downloading(graph):
    run, replies, calls, _ = graph
    with pytest.raises(ConfigError, match="owner_id"):
        Scope.parse({"section_id": "1-abc!2"})
    for owner in ("me", "user@example.org", "../me", OWNER + "\n", OWNER + "?query"):
        with pytest.raises(ConfigError, match="owner_id"):
            Scope.parse({"owner_id": owner, "section_id": "1-abc!2"})
    replies[LIST + EXPAND] = ({"value": [ROW | {"parentSection": {"id": "other"}}]}, {})
    with pytest.raises(ValueError, match="onenote_page_invalid"):
        run()
    assert calls == [LIST + EXPAND]
    for identity in ("..", "x/y", "x?query", "%2F", "x\n"):
        with pytest.raises(ConfigError):
            Scope.parse({"owner_id": OWNER, "section_id": identity})
        calls.clear()
        replies[LIST + EXPAND] = ({"value": [ROW | {"id": identity}]}, {})
        with pytest.raises(ValueError, match="onenote_page_invalid"):
            run()
        assert calls == [LIST + EXPAND]


@pytest.mark.parametrize(
    ("body", "headers"),
    [
        (HTML, {"Content-Type": "application/json"}),
        (HTML, {"Content-Type": "text/html", "Content-Range": "bytes 0-5/10"}),
        (b"\xff" + HTML, {"Content-Type": "text/html"}),
        (HTML[:-10], {"Content-Type": "text/html"}),
    ],
)
def test_refuse_incomplete_content(graph, body, headers):
    run, replies, _, _ = graph
    replies[PAGE + "/content"] = (body, headers)
    with pytest.raises(ValueError, match="onenote_content_invalid"):
        run()


def test_refuse_content_redirect(graph):
    run, replies, calls, origin = graph
    replies[PAGE + "/content"] = (b"", {"Location": origin + "/resource"})
    with pytest.raises(ValueError, match="http_failure"):
        run()
    assert calls[-1] == PAGE + "/content"


def test_unreadable_pages(graph):
    run, replies, calls, origin = graph
    pages = [ROW | {"id": identity} for identity in ("a", ROW["id"], "z")]
    for page in pages[::2]:
        path = PAGE.rsplit("/", 1)[0] + "/" + page["id"]
        replies[path + EXPAND] = page, {}
        replies[path + "/content"] = replies[PAGE + "/content"]
    replies[LIST + EXPAND] = {"value": pages}, {}
    good = run("content")["changes"]
    roots = [r["root_id"] for r in good]
    content = PAGE + "/content"
    for key, answer in (
        (content, (403, {})),
        (content, None),
        (content, (b"partial", {"Content-Type": "text/html"})),
        (content, (b"", {"Location": origin + "/resource"})),
        (content, (b"", {"Location": "http://[bad"})),
        (content, (b"", {"Location": "/ÿ"})),
        (PAGE + EXPAND, (b"", {"Location": "http://[bad"})),
        (PAGE + EXPAND, (b"", {"Location": "/ÿ"})),
        (PAGE + EXPAND, None),
        (PAGE + EXPAND, (ROW | {"title": "Changed"}, {})),
        (PAGE + EXPAND, (ROW | {"parentSection": {"id": "other"}}, {})),
    ):
        before = replies.pop(key)
        if answer:
            replies[key] = answer
        rows = run("content")["changes"]
        assert [r["root_id"] for r in rows] == roots
        assert rows[::2] == good[::2] and rows[1]["sections"] == [{"text": "\0"}]
        assert run()["root_ids"] == sorted(roots)
        assert "/resource" not in calls
        replies[key] = before


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (403, "http_failure"),
        (401, "http_failure"),
        (429, "rate_header_invalid"),
        (503, "transient_failure"),
    ],
)
def test_failed_scan(graph, monkeypatch, status, code):
    run, replies, calls, _ = graph
    # A missing page must not mask a later source failure.
    pages = [ROW | {"id": "missing"}, ROW]
    if status != 403:
        pages.insert(0, ROW | {"id": "good"})
        path = PAGE.rsplit("/", 1)[0] + "/good"
        replies[path + EXPAND] = pages[0], {}
        replies[path + "/content"] = replies[PAGE + "/content"]
    replies[LIST + EXPAND] = {"value": pages}, {}
    replies[PAGE + "/content"] = status, {}
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    with pytest.raises(ValueError, match=code):
        run("content")
    assert calls[-1] == PAGE + "/content"


def test_quarantine_retries_and_revokes(graph, monkeypatch):
    _, replies, calls, origin = graph
    monkeypatch.setenv("FYRR_TEST_READER", "reader")
    other = ROW | {"id": "other"}
    replies[LIST + EXPAND] = {"value": [ROW, other]}, {}
    path = PAGE.rsplit("/", 1)[0] + "/other"
    replies[path + EXPAND] = other, {}
    content = PAGE + "/content"
    replies[path + "/content"] = replies[content]
    settings = {
        "api_endpoint": origin,
        "access_token": {"env": "FYRR_TEST_ONENOTE"},
        "profiles": [{"user_id": OTHER, "access_token": {"env": "FYRR_TEST_READER"}}],
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            dict(
                source_id="notes",
                provider="onenote",
                permissions="sync",
                settings=settings,
                scope={"owner_id": OWNER, "section_id": "1-abc!2"},
                limits=asdict(testkit.DEFAULT_LIMITS),
            ),
            revision_view=(lambda roots: known, lambda: next(chunks, [])),
        )

    rows = next(scan({}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    bad, good = known
    original = replies.pop(content)
    [batch] = scan(known).content(None)
    [marker] = batch.changes.to_pylist()
    assert marker["root_id"] == bad and marker["sections"][0]["text"] == "\0"
    assert not marker["readers"] and marker["permission_revision"] == "fyrr:require-proof:v1"
    grants = next(scan(known).permissions(None)).documents
    assert [grant.root_id for grant in grants if grant.readers] == [good]
    replies[content] = original
    calls.clear()
    assert not list(scan(known).content(batch.cursor))
    assert content in calls
    grants = next(scan(known).permissions(None)).documents
    assert {grant.root_id for grant in grants if grant.readers} == {bad, good}
