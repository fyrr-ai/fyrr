"""BookStack API through the installed provider, local HTTP and Arrow."""

from contextlib import contextmanager
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft202012Validator

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.bookstack.config import Scope
from fyrr_connectors.config import ConfigError

PRIMARY = "Token test-id:test-secret"
ALICE = "Token alice-id:alice-secret"
BOB = "Token bob-id:bob-secret"
SCOPE = {"book_ids": [42, 51]}
ALL = {"books": ["*"], "exclude": ["hr-internal"]}
BOOKS = ("/api/books", "0")
PAGES = ("/api/pages", "0")
HANDBOOK = {"id": 42, "slug": "handbook"}
HR = {"id": 50, "slug": "hr-internal"}
LATER = {"id": 51, "slug": "novinky"}
PAGE = {"book_id": 42, "id": 7, "draft": False}
DRAFT = {**PAGE, "id": 6, "draft": True}
DETAIL = {
    **PAGE,
    "name": "Příručka",
    "raw_html": "<p>na<b>sta</b>vení &amp; 修正</p><p>{{@78}}</p>",
    "html": "<p>Included from a private book</p>",
    "updated_at": "2026-02-01T10:00:00Z",
}


@pytest.fixture
def bookstack(monkeypatch):
    monkeypatch.setenv("BOOKSTACK_ID", "test-id")
    monkeypatch.setenv("BOOKSTACK_SECRET", "test-secret")
    with _server() as server:
        yield server


def listing(*rows):
    return {"total": len(rows), "data": list(rows)}


@contextmanager
def _server():
    first = [DRAFT, PAGE, *({**DRAFT, "id": i} for i in range(8, 106))]
    responses = {
        ("42", "0"): {"total": 101, "data": first},
        ("42", "100"): {"total": 101, "data": [{**DRAFT, "id": 106}]},
        "/api/pages/7": DETAIL,
        ("51", "0"): {"total": 0, "data": []},
    }
    views = {PRIMARY: responses}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            key: str | tuple[str, str] = self.path
            if url.path in ("/api/pages", "/api/books"):
                query = parse_qs(url.query)
                [book] = query.pop("filter[book_id]", [url.path])
                count = "500" if book == url.path else "100"
                [offset] = query.pop("offset")
                if query != {"sort": ["+id"], "count": [count]}:
                    return self.send_json(400, {})
                key = (book, offset)
            auth = self.headers.get("Authorization")
            calls.append((auth, key))
            if auth not in views:
                return self.send_json(401, {})
            if key not in views[auth]:
                return self.send_json(404, {})
            data = views[auth][key]
            if isinstance(data, list):
                data = data.pop(0)
            if isinstance(data, int):
                return self.send_json(data, {}, {"Retry-After": "0"})
            self.send_json(200, data)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "token_id": {"env": "BOOKSTACK_ID"},
            "token_secret": {"env": "BOOKSTACK_SECRET"},
        }
        yield settings, views, calls


def fixed(settings, kind, scope=SCOPE):
    return testkit.run_sync(
        "bookstack", kind, settings=settings, scope=scope, readers=["grp:docs"]
    ).documents[0]["body"]


def test_selected_pages(bookstack):
    settings, views, calls = bookstack
    [page] = fixed(settings, "content")["changes"]
    assert calls == [
        (PRIMARY, key) for key in [("42", "0"), "/api/pages/7", ("42", "100"), ("51", "0")]
    ]
    assert page["root_id"] == "bookstack:page:7"
    assert page["readers"] == ["grp:docs"]
    assert page["sections"][0]["text"] == "Příručka\n\nnastavení & 修正\n{{@78}}"
    assert page["metadata"] == {
        "source_type": "bookstack-page",
        "source_uri": settings["api_endpoint"] + "/link/7",
        "title": DETAIL["name"],
        "project": "42",
        "updated_at": DETAIL["updated_at"],
        "labels": [],
    }
    # A draft joined at the end after the first batch.
    views[PRIMARY]["42", "100"] = {"total": 102, "data": [{**DRAFT, "id": i} for i in (106, 107)]}
    listing = fixed(settings, "reconcile")
    assert listing["complete"] and listing["root_ids"] == [page["root_id"]]


@pytest.mark.parametrize(
    ("key", "changes", "error"),
    [
        (("42", "0"), {"total": True}, "pagination_invalid"),
        (("42", "0"), {"errors": ["partial"]}, "pagination_invalid"),
        (("42", "0"), {"total": 3}, "pagination_invalid"),
        (("42", "0"), {"data": [{**DRAFT, "id": i} for i in range(1, 102)]}, "pagination_invalid"),
        (("42", "100"), {"data": []}, "pagination_invalid"),
        (("42", "100"), {"data": [DRAFT]}, "pagination_invalid"),
        (("42", "100"), {"data": [{**PAGE, "book_id": 51}]}, "book_mismatch"),
        ("/api/pages/7", {"book_id": 51}, "book_mismatch"),
        ("/api/pages/7", {"id": 8}, "page_mismatch"),
        ("/api/pages/7", {"draft": True}, "page_mismatch"),
        ("/api/pages/7", {"partial": True}, "page_invalid"),
        ("/api/pages/7", {"draft": 0}, "page_invalid"),
        ("/api/pages/7", {"updated_at": "2026-02-01"}, "page_invalid"),
        ("/api/pages/7", {"raw_html": None}, "page_invalid"),
    ],
)
def test_incomplete_listing_fails(bookstack, key, changes, error):
    settings, views, _ = bookstack
    responses = views[PRIMARY]
    responses[key] = {**responses[key], **changes}
    with pytest.raises(ValueError, match=f"^bookstack_{error}$"):
        fixed(settings, "reconcile")


def test_book_scope():
    schema = Draft202012Validator(Scope.json_schema())
    names = ["příručka", "日本語", "c-drive-(old)"]
    for scope in (SCOPE, ALL, {"books": names}, {**ALL, "exclude": names}):
        schema.validate(scope)
        Scope.parse(scope)
    for scope in (
        {},
        {"book_ids": [42, 42]},
        {"book_ids": [0]},
        {**SCOPE, "books": ["*"]},
        {**SCOPE, "exclude": ["hr"]},
        {"books": []},
        {"books": ["*", "hr"]},
        {"books": ["a", "a"]},
        *({"books": [bad]} for bad in ("", "a/b", r"a\b", "?", ".", "..", "a b", "a\x01")),
        {"books": [42]},
        {"books": ["a\n"]},
        {**ALL, "exclude": ["*"]},
        {**ALL, "exclude": []},
        {**ALL, "exclude": ["hr", "hr"]},
    ):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError):
            Scope.parse(scope)


def test_capped_lists(bookstack):
    settings, views, calls = bookstack
    primary = views[PRIMARY]
    # The server may cap both endpoints below the requested count.
    primary["42", "0"] = {"total": 2, "data": [DRAFT]}
    primary["42", "1"] = {"total": 2, "data": [PAGE]}
    [legacy] = fixed(settings, "content")["changes"]
    primary[BOOKS] = {"total": 2, "data": [HANDBOOK]}
    primary["/api/books", "1"] = {"total": 2, "data": [HR]}
    primary[PAGES] = primary["42", "0"]
    primary["/api/pages", "1"] = primary["42", "1"]
    calls.clear()
    assert fixed(settings, "content", ALL)["changes"] == [legacy]
    assert [key for _, key in calls] == [
        BOOKS,
        ("/api/books", "1"),
        PAGES,
        ("/api/pages", "1"),
        "/api/pages/7",
    ]
    for path in ("/api/pages", "/api/books"):
        primary[path, "1"] = {"total": 2, "data": []}
        with pytest.raises(ValueError, match="bookstack_pagination_invalid"):
            fixed(settings, "reconcile", ALL)
        assert calls[-1] == (PRIMARY, (path, "1"))


def test_discovery(bookstack):
    settings, views, calls = bookstack
    [legacy] = fixed(settings, "content")["changes"]
    calls.clear()
    excluded = {**PAGE, "id": 8, "book_id": 50}
    primary = views[PRIMARY]
    primary[BOOKS] = listing(HANDBOOK, HR)
    primary[PAGES] = listing(DRAFT, PAGE, excluded)
    assert fixed(settings, "content", ALL)["changes"] == [legacy]
    assert calls == [(PRIMARY, key) for key in (BOOKS, PAGES, "/api/pages/7")]
    old = {**HR, "slug": "c-drive-(old)"}
    primary[BOOKS] = listing(HANDBOOK, old)
    assert fixed(settings, "content", {"books": ["handbook"]})["changes"] == [legacy]
    assert fixed(settings, "content", {**ALL, "exclude": [old["slug"]]})["changes"] == [legacy]
    later = {**DETAIL, "id": 9, "book_id": 51, "book_slug": "novinky"}
    primary[BOOKS] = listing(HANDBOOK, HR, LATER)
    primary[PAGES] = listing(PAGE, excluded, later)
    primary["/api/pages/9"] = later
    pages = fixed(settings, "content", ALL)["changes"]
    assert [(p["root_id"], p["metadata"]["project"]) for p in pages] == [
        ("bookstack:page:7", "42"),
        ("bookstack:page:9", "51"),
    ]
    assert fixed(settings, "content", {"books": ["novinky"]})["changes"] == pages[1:]
    # The listed book and timestamp alone miss an edit within one second.
    primary["/api/pages/9"] = {**later, "raw_html": "changed"}
    known = {row["root_id"]: row["source_revision"] for row in pages}
    source = dict(
        source_id="docs",
        provider="bookstack",
        permissions="fixed",
        readers=["grp:docs"],
        settings=settings,
        scope=ALL,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    [edit] = next(open_scan(source, known).content(None)).changes.to_pylist()
    assert edit["root_id"] == pages[1]["root_id"]
    assert edit["source_revision"] != pages[1]["source_revision"]


def open_scan(source, known):
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(chunks, []))
    )


@pytest.fixture
def delegated(bookstack, monkeypatch):
    settings, views, calls = bookstack
    profiles = []
    for user in ("alice", "bob"):
        env = "BOOKSTACK_" + user.upper()
        monkeypatch.setenv(env + "_ID", user + "-id")
        monkeypatch.setenv(env + "_SECRET", user + "-secret")
        profiles.append(
            {
                "user_id": user,
                "token_id": {"env": env + "_ID"},
                "token_secret": {"env": env + "_SECRET"},
            }
        )
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "bookstack",
        "permissions": "sync",
        "settings": settings,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known, scope=SCOPE):
        return open_scan({**source, "scope": scope}, known)

    return scan, settings, views, calls


def test_delegated_pages(delegated):
    scan, settings, views, calls = delegated
    full = views[PRIMARY]
    empty = {"total": 0, "data": []}
    states = {
        "full": full,
        "redacted": {**full, "/api/pages/7": {**DETAIL, "raw_html": "redacted"}},
        "broken": {**full, "/api/pages/7": {**DETAIL, "raw_html": "<template>hidden"}},
        "absent": {("42", "0"): empty, ("51", "0"): empty},
        "denied": {**full, ("51", "0"): 403},
    }
    revisions = {}
    root = "bookstack:page:7"
    for state in ("full", "redacted"):
        views[PRIMARY] = states[state]
        [row] = next(scan({}).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[state] = row["source_revision"]
    assert revisions["full"] != revisions["redacted"]
    assert {auth for auth, _ in calls} == {PRIMARY}

    # A complete view proves only the revision shared by all three reads.
    views[PRIMARY] = views[ALICE] = views[BOB] = full
    assert not next(scan({}).permissions(None)).documents
    for primary, alice, published in product(
        ("full", "redacted", "broken", "absent"), states, ("full", "redacted", "stale")
    ):
        views[PRIMARY], views[ALICE] = states[primary], states[alice]
        revision = revisions.get(published, "stale")
        [grant] = next(scan({root: revision}).permissions(None)).documents
        expected = tuple(
            f"usr:profile:docs:{user}"
            for user, personal in (("alice", alice), ("bob", "full"))
            if personal == primary == published
        )
        assert grant.root_id == root and grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)

    known = {root: revisions["full"]}
    partial = {**full, ("51", "0"): {"total": 1, "data": []}}
    views[PRIMARY] = partial
    with pytest.raises(ValueError, match="bookstack_pagination_invalid"):
        next(scan(known).permissions(None))
    views[PRIMARY], views[ALICE] = full, partial
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]

    # A successful subset differs from a failure after the first book.
    other = {**DETAIL, "id": 8, "book_id": 51}
    second = {("51", "0"): {"total": 1, "data": [other]}, "/api/pages/8": other}
    views[PRIMARY] = {**full, **second}
    views[ALICE] = {("42", "0"): empty, **second}
    both = {
        row["root_id"]: row["source_revision"]
        for row in next(scan({}).content(None)).changes.to_pylist()
    }
    grants = next(scan(both).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        root: ("usr:profile:docs:bob",),
        "bookstack:page:8": ("usr:profile:docs:alice",),
    }
    views[PRIMARY] = full
    [change] = next(scan(both).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == "bookstack:page:8"
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(both).permissions(None)).documents)


def test_token_components(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    alice, bob = settings["profiles"]
    views[BOB] = views[ALICE] = views[PRIMARY]
    [page] = next(scan({}).content(None)).changes.to_pylist()
    known = {page["root_id"]: page["source_revision"]}
    calls.clear()
    for field in ("token_id", "token_secret"):
        env = alice[field]["env"]
        with monkeypatch.context() as patch:
            patch.delitem(alice, field)
            with pytest.raises(ConfigError, match=field):
                scan(known)
        for account in (settings, bob, alice):
            with monkeypatch.context() as patch:
                patch.setitem(
                    alice, field, account["token_secret" if field == "token_id" else "token_id"]
                )
                with pytest.raises(ConfigError, match="separate token"):
                    scan(known)
        for value in ("test-id", "test-secret", "bob-id", "bob-secret"):
            with monkeypatch.context() as patch:
                patch.setenv(env, value)
                with pytest.raises(ConfigError, match="dedicated token"):
                    next(scan(known).permissions(None))
        assert not calls
        for value in (None, "x:y", "a b", "a\n", "ř"):
            with monkeypatch.context() as patch:
                if value is None:
                    patch.delenv(env)
                else:
                    patch.setenv(env, value)
                [grant] = next(scan(known).permissions(None)).documents
                assert grant.readers == ("usr:profile:docs:bob",)
                assert [auth for auth, _ in calls] == ([PRIMARY] * 4 + [BOB] * 4) * 2
                calls.clear()
    bob["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan(known)
    settings["profiles"].clear()
    monkeypatch.setenv("BOOKSTACK_ID", "test:id")
    with pytest.raises(ConfigError, match="invalid BookStack token"):
        fixed(settings, "content")
    assert not calls


def test_incomplete_discovery(delegated):
    scan, settings, views, _ = delegated
    primary = views[PRIMARY]
    known = {"bookstack:page:7": "indexed"}
    for books, code in (
        (listing(), "selection_invalid"),
        (listing(HANDBOOK), "selection_invalid"),
        (listing(HR), "selection_invalid"),
        (listing(HANDBOOK, HR, {**LATER, "slug": "handbook"}), "book_invalid"),
        (listing(HANDBOOK, HR, {**LATER, "slug": None}), "book_invalid"),
        (listing(HANDBOOK, HR, HR), "pagination_invalid"),
    ):
        primary[BOOKS] = books
        with pytest.raises(ValueError, match="bookstack_" + code):
            next(scan(known, ALL).content(None))
    primary[BOOKS] = listing(HANDBOOK, HR)
    settings["profiles"].clear()
    with pytest.raises(ValueError, match="bookstack_selection_invalid"):
        next(scan(known, {"books": ["unknown"]}).permissions(None))


def test_deleted_during_walk(delegated, subtests):
    scan, _, views, _ = delegated
    primary = views[PRIMARY]
    primary[BOOKS] = listing(HANDBOOK, HR)
    drafts = [{**DRAFT, "id": i} for i in range(1, 501)]
    last = {**DETAIL, "id": 501}
    first = {"total": 501, "data": drafts}
    primary["/api/pages", "500"] = {"total": 500, "data": []}
    primary[PAGES] = [first, listing(*drafts[1:], last)]
    primary["/api/pages/501"] = last
    [page] = next(scan({}, ALL).content(None)).changes.to_pylist()
    assert page["root_id"] == "bookstack:page:501"
    known = {page["root_id"]: page["source_revision"]}
    # Losing two pages puts the requested offset beyond the new total.
    shrunk = listing(*drafts[2:], last)
    primary["/api/pages", "500"] = {"total": 499, "data": []}
    with subtests.test("content"):
        primary[PAGES] = [first, shrunk]
        [recovered] = next(scan({}, ALL).content(None)).changes.to_pylist()
        assert recovered == page
    with subtests.test("permissions"):
        primary[PAGES] = shrunk
        views[ALICE] = {**primary, PAGES: [first, shrunk, shrunk]}
        [grant] = next(scan(known, ALL).permissions(None)).documents
        assert grant.root_id == page["root_id"] and grant.readers == ("usr:profile:docs:alice",)

    primary["/api/pages", "500"] = {"total": 500, "data": []}
    primary[PAGES] = [listing(), first, {"total": 500, "data": drafts[1:]}]
    primary["/api/pages", "499"] = {"total": 500, "data": []}
    with pytest.raises(ValueError, match="bookstack_pagination_invalid"):
        next(scan(known, ALL).content(None))
    primary[PAGES] = [listing(last), listing(), listing()]
    primary["/api/pages/501"] = 404
    [deleted] = next(scan(known, ALL).content(None)).changes.to_pylist()
    assert deleted["op"] == "delete" and deleted["root_id"] == page["root_id"]
    primary[PAGES] = listing(last)
    with pytest.raises(ValueError, match="http_failure"):
        next(scan(known, ALL).content(None))


def test_reader_scans(delegated, monkeypatch):
    scan, _, views, calls = delegated
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    other = {**DETAIL, "id": 8, "book_id": 51}
    views[PRIMARY].update(
        {BOOKS: listing(HANDBOOK, HR, LATER), PAGES: listing(PAGE, other), "/api/pages/8": other}
    )
    views[PRIMARY]["51", "0"] = listing(other)
    views[ALICE] = {**views[PRIMARY], PAGES: listing(other)}
    views[BOB] = {**views[PRIMARY], PAGES: listing(PAGE), ("51", "0"): listing()}
    known = {
        r["root_id"]: r["source_revision"]
        for r in next(scan({}, ALL).content(None)).changes.to_pylist()
    }

    def grants(scope=ALL):
        return [g.readers for g in next(scan(known, scope).permissions(None)).documents]

    bob = ("usr:profile:docs:bob",)
    assert grants() == [bob, ("usr:profile:docs:alice",)]
    assert all(auth == PRIMARY for auth, key in calls if key == BOOKS)
    for status in (401, 403, 404):
        views[ALICE][PAGES] = status
        assert grants() == [bob, ()]
    for response, code in (
        (400, "http_failure"),
        (500, "transient_failure"),
        (503, "transient_failure"),
        (429, "rate_limited"),
        ({"total": 100001, "data": []}, "document_limit"),
        (listing({**other, "draft": 1}), "bookstack_page_invalid"),
        (listing(other, other), "bookstack_pagination_invalid"),
        (b"not JSON", "response_invalid"),
    ):
        views[ALICE][PAGES] = response
        with pytest.raises(ValueError, match=code):
            grants()
        views[ALICE]["51", "0"] = response
        assert grants(SCOPE) == [bob, ()]
    views[ALICE][PAGES] = listing({**other, "book_slug": "handbook"})
    with pytest.raises(ValueError, match="bookstack_book_mismatch"):
        grants()
    views[ALICE][PAGES] = listing(other)
    views[ALICE]["/api/pages/8"] = {**other, "id": 7}
    with pytest.raises(ValueError, match="bookstack_page_mismatch"):
        grants()
    monkeypatch.setattr(_http, "MAX_PAGES", 5)
    views[ALICE][PAGES] = 500
    with pytest.raises(ValueError, match="request_limit"):
        grants()
    views[ALICE]["51", "0"] = 500
    assert grants(SCOPE) == [bob, ()]


if __name__ == "__main__":
    import json
    import sys

    with _server() as (settings, views, _):
        views[ALICE] = views[PRIMARY]
        print(json.dumps({"endpoint": settings["api_endpoint"]}), flush=True)
        sys.stdin.read()
