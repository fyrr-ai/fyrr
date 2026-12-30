"""Coda documents through the installed provider, local HTTP and Arrow."""

from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft202012Validator

from fyrr_connectors import runtime, testkit
from fyrr_connectors.coda.config import Scope
from fyrr_connectors.config import ConfigError

PAGES = "/apis/v1/docs/Ab-C_1/pages"
CONTENT = PAGES + "/canvas-A/content"
MORE_PAGES = PAGES + "?pageToken=p%2B1"
MORE_LINES = CONTENT + "?pageToken=l%2F2"
ORIGIN = "https://coda.io"
PRIMARY = "Bearer test-token"
SCOPE = {"doc_id": "Ab-C_1"}
DOCS = {"doc_ids": ["Ab-C_1", "other", "private"], "exclude": ["private"]}
OTHER = "/apis/v1/docs/other/pages"
OTHER_CONTENT = OTHER + "/canvas-A/content"


def page(key, **extra):
    return {
        "id": f"canvas-{key}",
        "type": "page",
        "name": f"Guide {key}",
        "href": f"{ORIGIN}{PAGES}/canvas-{key}",
        "browserLink": f"{ORIGIN}/d/_dAb-C_1/Guide_s{key}",
        "isHidden": False,
        "isEffectivelyHidden": False,
        "contentType": "canvas",
        "children": [],
        **extra,
    }


def line(key, text, fmt="plainText"):
    return {
        "id": f"cl-{key}",
        "type": "line",
        "itemContent": {"style": "paragraph", "format": fmt, "content": text},
    }


@pytest.fixture
def coda(monkeypatch):
    monkeypatch.setenv("FYRR_CODA_TOKEN", "test-token")
    responses = {
        PAGES: {
            "items": [
                page("A", subtitle="Příručka", updatedAt="2026-01-02T03:04:05Z"),
                page("B", isHidden=True, isEffectivelyHidden=True),
                page("C", isEffectivelyHidden=True),
                page("D", contentType="embed"),
                page("E", contentType="syncPage"),
            ],
            "nextPageToken": "p+1",
            "nextPageLink": ORIGIN + MORE_PAGES,
        },
        MORE_PAGES: {"items": [page("F")]},
        CONTENT: {
            "href": ORIGIN + CONTENT,
            "items": [line(1, "Žlutý")],
            "nextPageToken": "l/2",
        },
        MORE_LINES: {"href": ORIGIN + MORE_LINES, "items": [line(2, ""), line(3, "東京")]},
        PAGES + "/canvas-F/content": {
            "href": "https://docs.superhuman.com" + PAGES + "/canvas-F/content",
            "items": [],
        },
    }
    views = {PRIMARY: responses}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append((auth, self.path))
            if auth not in views or self.headers.get("X-Coda-Doc-Version") != "latest":
                return self.send_json(401, {})
            if self.path not in views[auth]:
                return self.send_json(404, {})
            reply = views[auth][self.path]
            self.send_json(*(reply if isinstance(reply, tuple) else (200, reply)))

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "api_token": {"env": "FYRR_CODA_TOKEN"}}
        yield settings, views, calls


def fixed(settings, kind, scope=SCOPE):
    return testkit.run_sync(
        "coda", kind, settings=settings, scope=scope, readers=["grp:docs"]
    ).documents[0]["body"]


def test_visible_canvases(coda):
    settings, _, calls = coda
    guide, empty = fixed(settings, "content")["changes"]
    assert calls == [
        (PRIMARY, path)
        for path in [PAGES, CONTENT, MORE_LINES, MORE_PAGES, PAGES + "/canvas-F/content"]
    ]
    assert guide["root_id"] == "coda:Ab-C_1:canvas-A"
    assert guide["readers"] == ["grp:docs"]
    assert guide["sections"][0]["text"] == "Guide A\n\nPříručka\n\nŽlutý\n\n東京"
    assert guide["metadata"] == {
        "source_uri": "https://coda.io/d/_dAb-C_1/Guide_sA",
        "source_type": "coda-page",
        "title": "Guide A",
        "project": "Ab-C_1",
        "labels": [],
        "updated_at": "2026-01-02T03:04:05Z",
    }
    assert empty["sections"][0]["text"] == "Guide F"
    legacy = calls.copy()
    calls.clear()
    assert fixed(settings, "content", {"doc_ids": ["Ab-C_1"]})["changes"] == [guide, empty]
    assert calls == legacy
    calls.clear()
    listing = fixed(settings, "reconcile")
    assert calls == legacy * 2
    assert listing["complete"] and listing["root_ids"] == [guide["root_id"], "coda:Ab-C_1:canvas-F"]


@pytest.mark.parametrize(
    ("path", "changes", "error"),
    [
        (PAGES, {"href": ORIGIN + "/apis/v1/docs/other/pages"}, "scope_mismatch"),
        (PAGES, {"items": [page("A", href=ORIGIN + PAGES + "/canvas-X")]}, "scope_mismatch"),
        (PAGES, {"items": [page("A", isHidden=0)]}, "page_invalid"),
        (PAGES, {"items": [page("A", isEffectivelyHidden=None)]}, "page_invalid"),
        (PAGES, {"items": [None]}, "pagination_invalid"),
        (MORE_PAGES, {"items": [page("C")]}, "id_invalid"),
        (CONTENT, {"href": ORIGIN + PAGES + "/canvas-X/content"}, "scope_mismatch"),
        (MORE_LINES, {"items": [line(1, "overlap")]}, "id_invalid"),
        (MORE_LINES, {"nextPageToken": "l/2"}, "pagination_invalid"),
        (MORE_PAGES, {"nextPageLink": ORIGIN + MORE_PAGES}, "pagination_invalid"),
        (PAGES, {"nextPageLink": ORIGIN + PAGES + "?pageToken=x"}, "pagination_invalid"),
        (CONTENT, {"nextPageToken": ""}, "pagination_invalid"),
        (MORE_LINES, {"items": []}, "pagination_invalid"),
        (MORE_PAGES, {"partial": True}, "pagination_invalid"),
        (MORE_LINES, {"errors": ["denied"]}, "pagination_invalid"),
        (CONTENT, {"items": [line(1, "text") | {"truncated": True}]}, "pagination_invalid"),
        (MORE_PAGES, {"truncated": True}, "pagination_invalid"),
        (PAGES, {"items": [page("A", isHidden=True)]}, "page_invalid"),
    ],
)
def test_incomplete_scan_cannot_reconcile(coda, path, changes, error):
    settings, views, _ = coda
    views[PRIMARY][path].update(changes)
    with pytest.raises(ValueError, match=f"^coda_{error}$"):
        fixed(settings, "reconcile")


@pytest.mark.parametrize(
    ("path", "changes", "error"),
    [
        (PAGES, {"items": [page("A", browserLink=ORIGIN + "/d/_dOther/X_sA")]}, "page_invalid"),
        (PAGES, {"items": [page("A", updatedAt="2026-01-02")]}, "timestamp_invalid"),
        (PAGES, {"items": [page("A", contentType="unknown")]}, "page_invalid"),
        (CONTENT, {"items": [None]}, "line_invalid"),
        (CONTENT, (404, {}), "line_invalid"),
        (CONTENT, (410, {}), "line_invalid"),
        (CONTENT, (200, b"not JSON"), "line_invalid"),
        (CONTENT, {"items": [line(1, None)]}, "line_invalid"),
        (CONTENT, {"items": [{"id": "cl-1", "type": "line"}]}, "line_invalid"),
        (CONTENT, {"items": [line(1, "text") | {"type": "table"}]}, "line_invalid"),
        (CONTENT, {"items": [line(1, "text", "html")]}, "line_invalid"),
        (PAGES, {"items": [page("A", name="")]}, "page_invalid"),
        (CONTENT, {"items": [line(1, "x" * 100)]}, "content_limit"),
    ],
)
def test_quarantine_canvas(coda, monkeypatch, path, changes, error):
    settings, views, _ = coda
    if error == "content_limit":
        monkeypatch.setattr("fyrr_connectors.coda.connector.MAX_RESPONSE", 99)
    data = views[PRIMARY]
    if isinstance(changes, tuple):
        data[path] = changes
    else:
        data[path].update(changes)
    data[PAGES]["items"].insert(0, page("before"))
    before = PAGES + "/canvas-before/content"
    data[before] = {"href": ORIGIN + before, "items": []}
    for _ in range(2):
        first, middle, last = fixed(settings, "content")["changes"]
        assert middle["sections"] == [{"text": "\0"}]
        assert first["sections"] != middle["sections"] != last["sections"]
    assert fixed(settings, "reconcile")["root_ids"] == sorted(
        r["root_id"] for r in (first, middle, last)
    )
    data[PAGES] = {"items": [data[PAGES]["items"][1]]}
    with pytest.raises(ValueError, match=f"^coda_{error}$"):
        fixed(settings, "content")
    views.clear()
    with pytest.raises(ValueError, match=r"^http_failure$"):
        fixed(settings, "content")


def test_unusable_page_id(coda):
    settings, views, calls = coda
    views[PRIMARY][PAGES]["items"] = [page("../other"), page("A", id=None)]
    for kind in ("content", "reconcile"):
        with pytest.raises(ValueError, match=r"^coda_id_invalid$"):
            fixed(settings, kind)
    assert [path for _, path in calls] == [PAGES, MORE_PAGES, PAGES + "/canvas-F/content"] * 2


def test_document_scope():
    schema = Draft202012Validator(Scope.json_schema())
    for scope in (SCOPE, DOCS, {"doc_ids": [str(i) for i in range(256)]}):
        schema.validate(scope)
        Scope.parse(scope)
    for scope in (
        {},
        {**SCOPE, **DOCS},
        {**SCOPE, "exclude": ["other"]},
        {"doc_ids": []},
        {"doc_ids": ["*", "other"]},
        {"doc_ids": ["other", "other"]},
        {"doc_ids": [str(i) for i in range(257)]},
        {**DOCS, "exclude": ["other", "other"]},
        {**DOCS, "exclude": []},
        *(
            scope
            for doc in ("*", "", "one/pages/../two", "one\n", "a b", 42)
            for scope in ({"doc_id": doc}, {"doc_ids": [doc]}, {**DOCS, "exclude": [doc]})
        ),
    ):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    for excluded in (["typo"], DOCS["doc_ids"]):
        with pytest.raises(ConfigError, match="exclude"):
            Scope.parse({**DOCS, "exclude": excluded})


@pytest.fixture
def delegated(coda, monkeypatch):
    settings, views, calls = coda
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_CODA_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "api_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "coda",
        "permissions": "sync",
        "settings": settings,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known, scope=SCOPE):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {**source, "scope": scope},
            revision_view=(
                lambda roots: {r: known[r] for r in roots if r in known},
                lambda: next(chunks, []),
            ),
        )

    return scan, views, calls, profiles


def test_delegated_canvases(delegated, monkeypatch):
    scan, views, calls, profiles = delegated
    full = views[PRIMARY]
    first = full[PAGES]["items"][0]
    states = {
        "full": full,
        "bad": {**full, CONTENT: {"href": ORIGIN + CONTENT, "items": [line(1, None)]}},
        "redacted": {**full, MORE_LINES: {"href": ORIGIN + MORE_LINES, "items": [line(2, "…")]}},
        "hidden": {
            **full,
            PAGES: {**full[PAGES], "items": [{**first, "isEffectivelyHidden": True}]},
        },
        "partial": {**full, MORE_PAGES: {**full[MORE_PAGES], "truncated": True}},
    }
    a, f = "coda:Ab-C_1:canvas-A", "coda:Ab-C_1:canvas-F"
    revisions = {}
    for state in ("full", "redacted"):
        views[PRIMARY] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
    assert revisions["full"][a] != revisions["redacted"][a]
    assert {auth for auth, _ in calls} == {PRIMARY}
    known = revisions["full"]
    revisions["stale"] = {a: "old", f: "old"}
    views["Bearer bob"] = full
    # Page A varies with the view. F is identical in every complete scan.
    for primary, alice, published in product(
        ("full", "redacted", "hidden", "bad"), states, revisions
    ):
        views[PRIMARY], views["Bearer alice"] = states[primary], states[alice]
        grants = next(scan(revisions[published]).permissions(None)).documents
        assert [g.root_id for g in grants] == [a, f]
        for grant in grants:
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, personal in (("alice", alice), ("bob", "full"))
                if personal != "partial"
                and published != "stale"
                and (grant.root_id == f or personal == primary == published)
            )
            assert grant.readers == expected
            revision = revisions[published][grant.root_id]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                expected
            )

    missing = {**full, PAGES: {"items": [first, page("B", id=None)]}}
    views[PRIMARY] = missing
    with pytest.raises(ValueError, match=r"^coda_id_invalid$"):
        next(scan(known).permissions(None))

    # Alice's incomplete view must not delay Bob's loss of page A.
    views[PRIMARY] = views["Bearer alice"] = full
    both = ("usr:profile:docs:alice", "usr:profile:docs:bob")
    assert [g.readers for g in next(scan(known).permissions(None)).documents] == [both, both]
    views["Bearer alice"], views["Bearer bob"] = missing, states["hidden"]
    grants = next(scan(known).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {a: (), f: (both[1],)}
    views["Bearer bob"] = full
    views[PRIMARY] = states["partial"]
    with pytest.raises(ValueError, match="coda_pagination_invalid"):
        next(scan(known).permissions(None))
    views[PRIMARY], views["Bearer alice"] = full, states["partial"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
    assert not next(scan({}).permissions(None)).documents
    views[PRIMARY] = states["hidden"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == a
    views[PRIMARY] = views["Bearer alice"] = full
    for value in (None, "bad token"):
        with monkeypatch.context() as patch:
            if value is None:
                patch.delenv("FYRR_CODA_ALICE")
            else:
                patch.setenv("FYRR_CODA_ALICE", value)
            calls.clear()
            assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
            assert {auth for auth, _ in calls} == {PRIMARY, "Bearer bob"}
    profiles.clear()
    assert [g.readers for g in next(scan(known).permissions(None)).documents] == [(), ()]


def test_profile_bindings(coda, monkeypatch):
    settings, _, calls = coda
    monkeypatch.setenv("FYRR_CODA_ALICE", "test-token ")
    alice = {"user_id": "alice", "api_token": {"env": "FYRR_CODA_ALICE"}}
    settings["profiles"] = [alice]

    def permissions():
        return testkit.run_sync(
            "coda", "permissions", settings=settings, scope=SCOPE, permissions="sync"
        )

    with pytest.raises(ConfigError, match="dedicated token"):
        permissions()
    monkeypatch.setenv("FYRR_CODA_ALICE", "alice")
    settings["profiles"] = [alice, {**alice, "api_token": {"env": "FYRR_CODA_BOB"}}]
    with pytest.raises(ConfigError, match="duplicate user ID"):
        permissions()
    settings["profiles"] = [{**alice, "api_token": settings["api_token"]}]
    with pytest.raises(ConfigError, match="dedicated token"):
        permissions()
    assert not calls


@pytest.fixture
def documents(delegated):
    scan, views, calls, _ = delegated
    data = views[PRIMARY]
    data[OTHER] = {
        "items": [
            page("A", href=ORIGIN + OTHER + "/canvas-A", browserLink=ORIGIN + "/d/_dother/Guide_sA")
        ]
    }
    data[OTHER_CONTENT] = {"href": ORIGIN + OTHER_CONTENT, "items": [line(1, "Druhý")]}
    return scan, views, calls


def test_documents(documents):
    scan, views, calls = documents
    [first] = scan({}, {"doc_ids": ["Ab-C_1"]}).content(None)
    known = {r["root_id"]: r["source_revision"] for r in first.changes.to_pylist()}
    calls.clear()
    [added] = scan(known, DOCS).content(first.cursor)
    [row] = added.changes.to_pylist()
    assert (row["root_id"], row["project"]) == ("coda:other:canvas-A", "other")
    assert [path for _, path in calls] == [
        PAGES,
        CONTENT,
        MORE_LINES,
        MORE_PAGES,
        PAGES + "/canvas-F/content",
        OTHER,
        OTHER_CONTENT,
    ]
    [both] = scan({}, DOCS).content(None)
    assert {r["root_id"]: r["project"] for r in both.changes.to_pylist()} == {
        "coda:Ab-C_1:canvas-A": "Ab-C_1",
        "coda:Ab-C_1:canvas-F": "Ab-C_1",
        "coda:other:canvas-A": "other",
    }
    # Even the last page can disappear between the listing and the body request.
    views[PRIMARY][OTHER_CONTENT] = (404, {})
    only = {"doc_ids": ["other"]}
    indexed = {row["root_id"]: row["source_revision"]}
    assert not list(scan(indexed, only).content(None))
    views[PRIMARY][OTHER] = {"items": []}
    [deleted] = scan(indexed, only).content(None)
    [change] = deleted.changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", row["root_id"])


@pytest.mark.parametrize(
    "path,status,reason",
    [
        (PAGES, 400, "transient_failure"),
        (PAGES, 403, "forbidden"),
        (PAGES, 404, "not_found"),
        (MORE_PAGES, 500, "transient_failure"),
        (CONTENT, 503, "transient_failure"),
    ],
)
def test_unread_document(documents, monkeypatch, path, status, reason):
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    scan, views, _ = documents
    data = views[PRIMARY]
    [first] = scan({}, DOCS).content(None)
    known = {r["root_id"]: r["source_revision"] for r in first.changes.to_pylist()}
    views["Bearer bob"] = data
    views["Bearer alice"] = {**data, path: (status, {})}
    other = "coda:other:canvas-A"
    [grants] = scan(known, DOCS).permissions(None)
    bob = ("usr:profile:docs:bob",)
    both = ("usr:profile:docs:alice", *bob)
    assert {d.root_id: d.readers for d in grants.documents} == {
        root: both if root == other else bob for root in known
    }
    [members] = scan(known, DOCS).members(None)
    assert [u.id for u in members.users] == ["profile:docs:alice", "profile:docs:bob"]

    data[path] = (status, {})
    views["Bearer alice"][OTHER] = {"items": []}
    [grants] = scan(known, DOCS).permissions(None)
    expected = {other: bob}
    if reason != "transient_failure":
        expected.update({root: () for root in known if root != other})
    assert {d.root_id: d.readers for d in grants.documents} == expected
    data[OTHER_CONTENT]["items"] = [line(1, "Updated")]
    source = scan(known, DOCS)
    [updated] = source.content(first.cursor)
    [row] = updated.changes.to_pylist()
    assert (row["op"], row["root_id"]) == ("upsert", other)
    assert source._unread_counts() == {reason: 1}
    [listing] = scan(known, DOCS).listing(None)
    assert listing.complete and set(listing.root_ids) == known.keys()
    data[OTHER] = {"items": []}
    [deleted] = scan(known, DOCS).content(first.cursor)
    [row] = deleted.changes.to_pylist()
    assert (row["op"], row["root_id"]) == ("delete", other)


def test_reader_revision(documents):
    scan, views, _ = documents
    data = views[PRIMARY]
    [first] = scan({}, DOCS).content(None)
    known = {r["root_id"]: r["source_revision"] for r in first.changes.to_pylist()}
    views["Bearer bob"] = data
    views["Bearer alice"] = {**data, OTHER_CONTENT: {**data[OTHER_CONTENT], "items": []}}
    [grants] = scan(known, DOCS).permissions(None)
    bob = ("usr:profile:docs:bob",)
    assert {d.root_id: d.readers for d in grants.documents} == {
        root: bob if root == "coda:other:canvas-A" else ("usr:profile:docs:alice", *bob)
        for root in known
    }


def test_partial_listing(coda, monkeypatch):
    settings, views, _ = coda
    # Without a revision view, a failed doc cannot contribute its previous IDs.
    assert not fixed(settings, "reconcile", DOCS)["complete"]
    data = views[PRIMARY]
    for failure, code in (
        ((401, {}), "http_failure"),
        ((429, {}), "rate_header_invalid"),
        ({"partial": True}, "coda_pagination_invalid"),
    ):
        data[OTHER] = failure
        with pytest.raises(ValueError, match=code):
            fixed(settings, "reconcile", DOCS)
    monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", 5)
    with pytest.raises(ValueError, match="request_limit"):
        fixed(settings, "content", DOCS)


def test_reader_request_limit(documents, monkeypatch):
    scan, views, _ = documents
    data = views[PRIMARY]
    views["Bearer alice"] = {**data, OTHER_CONTENT: {**data[OTHER_CONTENT], "nextPageToken": "x"}}
    monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", 7)
    with pytest.raises(ValueError, match="request_limit"):
        next(scan({}, DOCS).permissions(None))
