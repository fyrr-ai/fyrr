"""BookStack API through the installed provider, local HTTP and Arrow."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.bookstack.config import Scope
from fyrr_connectors.config import ConfigError

PRIMARY = "Token test-id:test-secret"
ALICE = "Token alice-id:alice-secret"
BOB = "Token bob-id:bob-secret"
SCOPE = {"book_ids": [42, 51]}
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
    responses = {
        ("42", "0"): {"total": 2, "data": [DRAFT]},
        ("42", "1"): {"total": 2, "data": [PAGE]},
        "/api/pages/7": DETAIL,
        ("51", "0"): {"total": 0, "data": []},
    }
    views = {PRIMARY: responses}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            key: str | tuple[str, str] = self.path
            if url.path == "/api/pages":
                query = parse_qs(url.query)
                [book] = query.pop("filter[book_id]")
                [offset] = query.pop("offset")
                if query != {"sort": ["+id"], "count": ["100"]}:
                    return self.send_json(400, {})
                key = (book, offset)
            auth = self.headers.get("Authorization")
            calls.append((auth, key))
            if auth not in views:
                return self.send_json(401, {})
            if key not in views[auth]:
                return self.send_json(404, {})
            self.send_json(200, views[auth][key])

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "token_id": {"env": "BOOKSTACK_ID"},
            "token_secret": {"env": "BOOKSTACK_SECRET"},
        }
        yield settings, views, calls


def fixed(settings, kind):
    return testkit.run_sync(
        "bookstack", kind, settings=settings, scope=SCOPE, readers=["grp:docs"]
    ).documents[0]["body"]


def test_selected_pages(bookstack):
    settings, views, calls = bookstack
    [page] = fixed(settings, "content")["changes"]
    assert calls == [
        (PRIMARY, key) for key in [("42", "0"), ("42", "1"), "/api/pages/7", ("51", "0")]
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
    views[PRIMARY]["42", "1"] = {"total": 3, "data": [PAGE, {**DRAFT, "id": 8}]}
    listing = fixed(settings, "reconcile")
    assert listing["complete"] and listing["root_ids"] == [page["root_id"]]


@pytest.mark.parametrize(
    ("key", "changes", "error"),
    [
        (("42", "0"), {"total": True}, "pagination_invalid"),
        (("42", "0"), {"errors": ["partial"]}, "pagination_invalid"),
        (("42", "0"), {"total": 3}, "pagination_invalid"),
        (("42", "1"), {"data": []}, "pagination_invalid"),
        (("42", "1"), {"data": [DRAFT]}, "pagination_invalid"),
        (("42", "1"), {"data": [{**PAGE, "book_id": 51}]}, "book_mismatch"),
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
    for books in ([42, 42], [0]):
        with pytest.raises(ConfigError, match=r"scope\.book_ids"):
            Scope.parse({"book_ids": books})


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
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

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
        "partial": {**full, ("51", "0"): {"total": 1, "data": []}},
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
    views[PRIMARY] = states["partial"]
    with pytest.raises(ValueError, match="bookstack_pagination_invalid"):
        next(scan(known).permissions(None))
    views[PRIMARY], views[ALICE] = full, states["partial"]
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
