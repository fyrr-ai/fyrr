"""The installed connector against a local Paperless-ngx API."""

import json
from dataclasses import asdict
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
import requests
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError

PROVIDER = "paperless-ngx"
DOC = dict(
    id=1,
    title="Účet",
    created="2026-03-21",
    content="茶" * 8000,
    correspondent=2,
    document_type=3,
    tags=[5, 4],
)


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv("PAPER_TOKEN", "test-token")
    state = SimpleNamespace(
        data={
            "documents": [DOC.copy()],
            "correspondents": [dict(id=2, name="Café")],
            "document_types": [dict(id=3, name="Invoice")],
            "tags": [dict(id=4, name="Paid"), dict(id=5, name="旅")],
        },
        calls=[],
        statuses=[],
        gone={},
        pages={},
        version_headers={"X-Api-Version": "10"},
        counts={},
        document_pages=[],
    )

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            state.calls.append(url.path)
            if (
                self.headers.get("Authorization") != "Token test-token"
                or self.headers.get("Accept") != "application/json; version=10"
            ):
                return self.send_json(401, {})
            if state.statuses == ["disconnect"]:
                return
            if state.statuses:
                return self.send_json(state.statuses.pop(0), {}, {"Retry-After": "0"})
            if url.path in state.gone:
                status, body = state.gone[url.path]
                return self.send_json(status, body, state.version_headers)
            rows = state.data.get(url.path.removeprefix("/api/").rstrip("/"))
            if rows is None:
                return self.send_json(400, {})
            params = parse_qs(url.query)
            page = int(params.pop("page")[0])
            size = int(params["page_size"][0])
            assert "version" not in params
            if url.path == "/api/documents/":
                state.document_pages.append((page, size))

            def link(n):
                query = params if n == 1 else dict(params, page=[str(n)])
                return state.origin + url.path + "?" + urlencode(query, doseq=True)

            start = (page - 1) * size
            body = dict(
                count=state.counts.get((url.path, page), len(rows)),
                results=rows[start : start + size],
                previous=link(page - 1) if start else None,
                next=link(page + 1) if start + size < len(rows) else None,
            )
            self.send_json(200, state.pages.get((url.path, page), body))

    with Serving(Handler) as server:
        state.origin = server.endpoint
        state.config = dict(
            settings=dict(api_endpoint=server.endpoint, token={"env": "PAPER_TOKEN"}),
            readers=["grp:office"],
            scope={},
        )
        state.source = dict(
            source_id="archive",
            provider=PROVIDER,
            permissions="fixed",
            limits=asdict(testkit.DEFAULT_LIMITS),
            **state.config,
        )
        yield state


def run(api, known, kind="content"):
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        api.source,
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    ).run(kind, "previous")


def test_archive(api):
    docs = api.data["documents"]
    docs.append(
        dict(DOC, id=2, title="", content=" \t\n", tags=[], correspondent=None, document_type=None)
    )
    api.statuses = [429]
    result = testkit.run_sync(PROVIDER, "content", **api.config)
    first, blank = result.documents[0]["body"]["changes"]
    meta = first["metadata"]
    assert meta["title"] == "Účet" and first["readers"] == ["grp:office"]
    assert meta["source_uri"] == api.origin + "/documents/1/details"
    assert meta["connector_map"] == dict(
        correspondent="Café", document_type="Invoice", tags=["Paid", "旅"], date="2026-03-21"
    )
    assert first["sections"][0]["text"].endswith(DOC["content"])
    assert "2026-03-21" in blank["sections"][0]["text"]
    assert len(api.calls) == 5
    known = {r["root_id"]: r["source_revision"] for r in [first, blank]}
    api.calls.clear()
    assert not [r for b in run(api, known) for r in b.changes.to_pylist()]
    assert len(api.calls) == 4
    api.data["tags"][0]["name"] = "Prêt"
    [changed] = run(api, known)
    assert "Prêt" in changed.changes.to_pylist()[0]["sections"][0]["text"]
    docs[0].update(correspondent=97, document_type=98, tags=[99, 4])
    [visible] = run(api, known)
    [row] = visible.changes.to_pylist()
    assert json.loads(row["connector_map"]) == dict(
        correspondent=None, document_type=None, tags=["Prêt"], date=DOC["created"]
    )
    docs.pop()
    docs[0]["content"] = "new version"
    api.gone["/api/documents/2/"] = 404, {"detail": "No Document matches the given query."}
    api.calls.clear()
    edit, delete = [r for b in run(api, known) for r in b.changes.to_pylist()]
    assert len(api.calls) == 9
    assert edit["sections"][0]["text"].endswith("new version")
    assert (delete["op"], delete["root_id"]) == ("delete", blank["root_id"])
    [listing] = run(api, known, "reconcile")
    assert listing.complete and list(listing.root_ids) == [first["root_id"]]


def test_pages(api, monkeypatch):
    # Terminate TLS in front of a server which advertises its internal HTTP address.
    origin = "https://archive.example.org"
    api.config["settings"]["api_endpoint"] = origin
    send = requests.Session.send

    def proxy(session, request, **kwargs):
        assert request.url.startswith(origin + "/api/")
        request.url = api.origin + request.path_url
        kwargs["proxies"] = {}
        return send(session, request, **kwargs)

    monkeypatch.setattr(requests.Session, "send", proxy)
    api.data["documents"] = [dict(DOC, id=n, content="") for n in range(1, 102)]
    stream = runtime.run(api.source, "content", None)
    assert len(next(stream)[1]) == 101
    with pytest.raises(StopIteration) as done:
        next(stream)
    assert done.value.value == 101
    assert len(api.calls) == 5
    stream = runtime.run(api.source, "reconcile", None)
    next(stream)
    with pytest.raises(StopIteration) as done:
        next(stream)
    assert done.value.value == 101
    api.counts["/api/documents/", 2] = 102
    with pytest.raises(ValueError, match="paperless_page_invalid"):
        list(run(api, {}, "reconcile"))
    api.counts.clear()
    docs = api.data["documents"]
    docs[-2], docs[-1] = docs[-1], docs[-2]
    with pytest.raises(ValueError, match="paperless_page_invalid"):
        list(run(api, {}, "reconcile"))
    docs[-1]["id"] = docs[-2]["id"]
    with pytest.raises(ValueError, match="paperless_page_invalid"):
        list(run(api, {}, "reconcile"))


def test_long_scans(api):
    text = "a" * 180_000
    api.data["documents"] = [
        dict(DOC, id=n, content=text if 101 <= n <= 200 else "short") for n in range(1, 202)
    ]
    rows = [r for b in run(api, {}) for r in b.changes.to_pylist()]
    assert [r["root_id"] for r in rows] == [f"paperless-ngx:{n}" for n in range(1, 202)]
    assert all(r["sections"][0]["text"].endswith(text) for r in rows[100:200])
    assert api.document_pages == [(1, 100), (2, 100), (3, 50), (4, 50), (3, 100)]


@pytest.mark.parametrize("kind", ["content", "reconcile"])
def test_failed_read(api, kind, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _: None)
    known = {"paperless-ngx:1": "old", "paperless-ngx:2": "old"}

    def fails(code):
        with pytest.raises(ValueError, match=f"^{code}$") as error:
            next(run(api, known, kind))
        assert runtime.failure_code(error.value) == code

    api.data["documents"] = []
    for status, code in [(503, "transient_failure"), (429, "rate_limited"), (403, "http_failure")]:
        api.statuses = [status] * 6
        fails(code)
    api.statuses = ["disconnect"]
    fails("transport_failure")
    api.statuses.clear()
    empty = dict(count=0, results=[], next=None, previous=None)
    for bad in [
        dict(empty, count=1),
        dict(empty, count=False),
        dict(empty, next=api.origin),
        dict(empty, previous="bad"),
        dict(empty, count=2, results=[DOC]),
    ]:
        api.pages["/api/documents/", 1] = bad
        fails("paperless_page_invalid")
    for key in [True, -1, 0, "2/../1"]:
        api.pages["/api/documents/", 1] = dict(empty, count=1, results=[dict(DOC, id=key)])
        fails("paperless_page_invalid")
    for raw in [b'{"count":1,"count":0,', b'{"extra":NaN,']:
        api.pages["/api/documents/", 1] = raw + json.dumps(empty)[1:].encode()
        fails("response_invalid")
    api.pages.clear()
    for bad in [
        dict(DOC, tags=[False]),
        dict(DOC, correspondent=True),
        dict(DOC, content=None),
        dict(DOC, created="2026-02-29"),
        dict(DOC, document_type="999"),
    ]:
        api.data["documents"] = [bad]
        fails("paperless_document_invalid")
    api.data["documents"] = []
    api.gone["/api/documents/1/"] = 404, {"detail": "Not found."}
    for reply in [(200, DOC), (404, {}), (404, b'{"detail":null,"detail":"Not found."}')]:
        api.gone["/api/documents/2/"] = reply
        fails(
            "response_invalid" if isinstance(reply[1], bytes) else "paperless_deletion_unverified"
        )

    api.gone["/api/documents/2/"] = api.gone["/api/documents/1/"]
    api.version_headers.clear()
    fails("paperless_deletion_unverified")


def test_fixed_only(api):
    with pytest.raises(ValueError, match="fixed_readers_required"):
        testkit.run_sync(PROVIDER, "content", permissions="sync", **api.config)
    for endpoint in [
        api.origin + "/api",
        "https://user@host",
        "https://host:99999",
        "https://[::1]x",
        "https://-host",
    ]:
        api.config["settings"]["api_endpoint"] = endpoint
        with pytest.raises(ConfigError):
            next(run(api, {}))
    assert not api.calls
    info = testkit.check_provider(PROVIDER)
    for port in (0, 65536, 99999):
        api.config["settings"]["api_endpoint"] = f"https://archive.example.org:{port}"
        with pytest.raises(AssertionError, match="api_endpoint"):
            testkit.check_config(info, api.config["settings"])
    api.config["settings"]["api_endpoint"] = "https://archive.example.org:65535"
    testkit.check_config(info, api.config["settings"])
