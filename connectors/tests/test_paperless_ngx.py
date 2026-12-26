"""The installed connector against a local Paperless-ngx API."""

import json
from dataclasses import asdict
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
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
                return self.send_json(status, body, {"X-Api-Version": "10"})
            rows = state.data.get(url.path.removeprefix("/api/").rstrip("/"))
            if rows is None:
                return self.send_json(400, {})
            params = parse_qs(url.query)
            page = int(params.pop("page")[0])
            assert params["page_size"] == ["100"] and "version" not in params

            def link(n):
                query = params if n == 1 else dict(params, page=[str(n)])
                return state.origin + url.path + "?" + urlencode(query, doseq=True)

            start = (page - 1) * 100
            body = dict(
                count=len(rows),
                results=rows[start : start + 100],
                previous=link(page - 1) if start else None,
                next=link(page + 1) if start + 100 < len(rows) else None,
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


def test_pages(api):
    api.data["documents"] = [dict(DOC, id=n, content="") for n in range(1, 102)]
    stream = runtime.run(api.source, "content", None)
    assert len(next(stream)[1]) == 101
    with pytest.raises(StopIteration) as done:
        next(stream)
    assert done.value.value == 101
    assert len(api.calls) == 5
    api.data["documents"][-1]["id"] = 100
    with pytest.raises(ValueError, match="paperless_page_invalid"):
        list(run(api, {}, "reconcile"))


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
        dict(DOC, tags=[99]),
        dict(DOC, correspondent=True),
        dict(DOC, content=None),
        dict(DOC, created="2026-02-29"),
        dict(DOC, document_type=999),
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
