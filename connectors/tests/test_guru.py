"""Guru collection reads through the installed provider, loopback HTTP and Arrow."""

import json
from base64 import b64encode
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.config import ConfigError
from fyrr_connectors.guru.config import Scope

COLLECTION = "11111111-1111-4111-8111-111111111111"
CARD = {
    "id": "22222222-2222-4222-8222-222222222222",
    "collection": {"id": COLLECTION},
    "preferredPhrase": "Příručka",
    "content": "<p>na<b>sta</b>vení &amp; 修正</p><script>hidden</script><p>🎯</p>",
    "slug": "aBcd1234/Guide",
    "cardType": "CARD",
    "shareStatus": "TEAM",
    "archived": False,
    "lastModified": "2026-03-01T10:00:00.000+0000",
}
PRIVATE = {**CARD, "id": "33333333-3333-4333-8333-333333333333", "shareStatus": "PRIVATE"}
ARCHIVED = {**CARD, "id": "44444444-4444-4444-8444-444444444444", "archived": True}
PUBLIC = {**CARD, "id": "55555555-5555-4555-8555-555555555555", "shareStatus": "PUBLIC"}
SEARCH = "/api/v1/search/query"
FIRST = SEARCH + "?queryType=cards&showArchived=false"
SECOND = SEARCH + "?token=next%2Bpage%3D"


@pytest.fixture
def guru(monkeypatch):
    monkeypatch.setenv("FYRR_GURU_TOKEN", "test-token")
    auth = "Basic " + b64encode(f"{COLLECTION}:test-token".encode()).decode()
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            calls.append(self.path)
            if self.headers.get("Authorization") != auth:
                return self.send_json(401, {})
            if self.path not in pages:
                return self.send_json(404, {})
            data, headers = pages[self.path]
            self.send_json(200, data, headers)

    with Serving(Handler) as server:
        link = f'< {server.endpoint}{SECOND} >; rel="next-page"; title="Next Page"'
        pages = {FIRST: ([PRIVATE, CARD], {"Link": link}), SECOND: ([ARCHIVED, PUBLIC], {})}

        def run(kind):
            return testkit.run_sync(
                "guru",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "collection_token": {"env": "FYRR_GURU_TOKEN"},
                },
                scope={"collection_id": COLLECTION},
                readers=["grp:docs"],
            )

        yield run, pages, calls, server.endpoint


def test_collection_cards(guru):
    run, pages, calls, _ = guru
    result = run("content")
    assert calls == [FIRST, SECOND]
    assert result.record_batches[0].num_rows == 2
    team, public = result.documents[0]["body"]["changes"]
    assert team["root_id"] == f"guru:card:{CARD['id']}"
    assert public["root_id"] == f"guru:card:{PUBLIC['id']}"
    assert (
        team["source_revision"]
        == public["source_revision"]
        == "6a3f98188348ea0debc02ad2e77c7ffe7371e04e3620dd468b283e0633bb72f5"
    )
    assert team["readers"] == ["grp:docs"]
    assert team["sections"][0]["text"] == "Příručka\n\nnastavení & 修正\n🎯"
    assert team["metadata"] == {
        "source_type": "guru-card",
        "source_uri": "https://app.getguru.com/card/aBcd1234/Guide",
        "project": COLLECTION,
        "title": "Příručka",
        "updated_at": "2026-03-01T10:00:00Z",
        "labels": [],
    }
    listing = run("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [team["root_id"], public["root_id"]]
    pages[FIRST] = ([{**CARD, "preferredPhrase": "New", "slug": "aBcd1234/New"}], {})
    [renamed] = run("content").documents[0]["body"]["changes"]
    assert renamed["root_id"] == team["root_id"]
    assert renamed["source_revision"] != team["source_revision"]
    pages[FIRST] = ([], {})
    empty = run("reconcile").documents[-1]["body"]
    assert empty["complete"] and empty["root_ids"] == []


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"collection": {"id": CARD["id"]}}, "collection_mismatch"),
        ({"id": ""}, "card_invalid"),
        ({"cardType": "QUESTION"}, "visibility_invalid"),
        ({"partial": True}, "visibility_invalid"),
        ({"draft": True}, "visibility_invalid"),
        ({"shareStatus": None}, "visibility_invalid"),
        ({"archived": 0}, "visibility_invalid"),
        ({"slug": "../other"}, "card_invalid"),
        ({"lastModified": "2026-01-01"}, "card_invalid"),
        ({"preferredPhrase": " "}, "card_invalid"),
        ({"content": None}, "card_invalid"),
    ],
)
def test_invalid_card_stops_reconciliation(guru, change, error):
    run, pages, _, _ = guru
    pages[SECOND] = ([{**PUBLIC, **change}], {})
    with pytest.raises(ValueError, match=f"^guru_{error}$"):
        run("reconcile")


@pytest.mark.parametrize(
    "link",
    [
        '<https://elsewhere.invalid/api/v1/search/query?token=x>; rel="next-page"',
        '<{origin}/api/v1/cards?token=x>; rel="next-page"',
        '<{origin}/api/v1/search/query?token=x&showArchived=true>; rel="next-page"',
        '<{origin}/api/v1/search/query?token=>; rel="next-page"',
        '<{origin}/api/v1/search/query?token=x>; rel="other"',
        '<{origin}/api/v1/search/query?token=next%2Bpage%3D>; rel="next-page"',
    ],
)
def test_invalid_continuation(guru, link):
    run, pages, calls, origin = guru
    pages[SECOND] = ([PUBLIC], {"Link": link.format(origin=origin)})
    with pytest.raises(ValueError, match=r"^guru_pagination_invalid$"):
        run("reconcile")
    assert calls == [FIRST, SECOND]


@pytest.mark.parametrize("data", [[], [PRIVATE], {"results": []}])
def test_incomplete_page(guru, data):
    run, pages, _, _ = guru
    pages[SECOND] = (data, {})
    with pytest.raises(ValueError, match=r"^guru_pagination_invalid$"):
        run("reconcile")


def test_collection_scope():
    for invalid in ("user@example.com", COLLECTION + "\n"):
        with pytest.raises(ConfigError, match="collection_id"):
            Scope.parse({"collection_id": invalid})

    for scope in (
        {},
        {"collection_id": COLLECTION, "collections": ["*"]},
        {"collection_id": COLLECTION, "exclude": [COLLECTION]},
        {"exclude": [COLLECTION]},
        {"collections": []},
        {"collections": ["*", COLLECTION]},
        {"collections": [COLLECTION, COLLECTION]},
        {"collections": [""]},
        {"collections": ["../other"]},
        {"collections": ["*"], "exclude": ["*"]},
        {"collections": ["*"], "exclude": [COLLECTION, COLLECTION]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)


@pytest.fixture
def delegated(monkeypatch):
    def basic(login, token):
        return "Basic " + b64encode(f"{login}:{token}".encode()).decode()

    monkeypatch.setenv("GURU_PRIMARY", "primary")
    primary = basic(COLLECTION, "primary")
    profiles = []
    views = {primary: {FIRST: [CARD, PUBLIC]}}
    calls = []
    for user in ("alice", "bob"):
        login = user + "@example.org"
        env = "GURU_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "username": login, "user_token": {"env": env}})
        views[basic(login, user)] = {
            f"/api/v1/cards/{card['id']}/extended": card for card in (CARD, PUBLIC)
        }

    class Handler(JsonHandler):
        def do_POST(self):
            query = json.loads(self.read_body())
            [identity] = query["collectionIds"]
            if query != {
                "collectionIds": [identity],
                "queryType": "cards",
                "showArchived": False,
                "maxResults": 50,
            }:
                return self.send_json(400, {})
            self.answer((identity, self.path))

        def do_GET(self):
            self.answer(self.path)

        def answer(self, key):
            auth = self.headers["Authorization"]
            calls.append((auth, key))
            data = views.get(auth, {}).get(key, 401)
            if isinstance(data, int):
                return self.send_json(data, {})
            if isinstance(data, tuple):
                return self.send_json(200, *data)
            self.send_json(200, data)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "collection_token": {"env": "GURU_PRIMARY"},
            "profiles": profiles,
        }
        source = {
            "source_id": "docs",
            "provider": "guru",
            "permissions": "sync",
            "settings": settings,
            "scope": {"collection_id": COLLECTION},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known, **options):
            chunks = iter([list(known.items())])
            return runtime.open_connector(
                {**source, **options}, revision_view=(lambda roots: known, lambda: next(chunks, []))
            )

        yield scan, settings, views, calls


def test_personal_card_access(delegated):
    scan, settings, views, calls = delegated
    primary, alice, bob = views.values()
    first, second = alice
    root, other = (f"guru:card:{card['id']}" for card in (CARD, PUBLIC))
    states = {
        "full": CARD,
        "redacted": {**CARD, "content": "short"},
        "private": {**CARD, "shareStatus": "PRIVATE"},
        "broken": {**CARD, "content": "<template>hidden"},
    }
    revisions = {}
    for state in ("full", "redacted"):
        primary[FIRST] = [states[state], PUBLIC]
        row, public = next(scan({}).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[state] = row["source_revision"]
    assert revisions["full"] != revisions["redacted"]
    assert calls == [(next(iter(views)), FIRST)] * 2
    assert not next(scan({}).permissions(None)).documents

    # Compare both cards to a model of published, collection and personal views.
    # An explicit denial is per card. A malformed second read loses the first too.
    bob[first] = 404
    for current, personal, published, late in product(
        states,
        ("full", "redacted", "private", "denied"),
        ("full", "redacted", "stale"),
        ("denied", "mismatch"),
    ):
        primary[FIRST] = [states[current], PUBLIC]
        alice[first] = states.get(personal, 403)
        alice[second] = 410 if late == "denied" else CARD
        revision = revisions.get(published, "stale")
        known = {root: revision, other: public["source_revision"]}
        grants = next(scan(known).permissions(None)).documents
        allow = late == "denied" and current == personal == published
        assert {g.root_id: g.readers for g in grants} == {
            root: ("usr:profile:docs:alice",) if allow else (),
            other: ("usr:profile:docs:bob",),
        }
        for g in grants:
            prefix = f"fyrr:proof:v1:{known[g.root_id]}:"
            assert g.permission_revision.startswith(prefix) == bool(g.readers)

    primary[FIRST] = [CARD, PUBLIC]
    alice[first], alice[second] = CARD, 403
    known = {root: revisions["full"], other: public["source_revision"]}
    assert [u.id for u in next(scan(known).members(None)).users] == [
        "profile:docs:alice",
        "profile:docs:bob",
    ]
    primary[FIRST] = [PUBLIC]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
    [delete] = next(scan(known).content(None)).changes.to_pylist()
    assert delete["op"] == "delete" and delete["root_id"] == root
    primary[FIRST] = 403
    with pytest.raises(ValueError, match="http_failure"):
        next(scan(known).permissions(None))
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)


def test_personal_credentials(delegated, monkeypatch):
    scan, settings, _, calls = delegated
    alice, bob = settings["profiles"]
    for field, value, message in (
        ("user_id", "bob", "duplicate user ID"),
        ("username", bob["username"].upper(), "duplicate Guru login"),
        ("username", "other:alice@example.org", "username"),
        ("user_token", settings["collection_token"], "dedicated token"),
        ("user_token", bob["user_token"], "dedicated token"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(alice, field, value)
            with pytest.raises(ConfigError, match=message):
                scan({})
    for shared in ("primary ", "bob\t"):
        monkeypatch.setenv("GURU_ALICE", shared)
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan({}).permissions(None))
    assert not calls
    monkeypatch.delenv("GURU_ALICE")
    known = {
        row["root_id"]: row["source_revision"]
        for row in next(scan({}).content(None)).changes.to_pylist()
    }
    grants = next(scan(known).permissions(None)).documents
    assert [g.readers for g in grants] == [("usr:profile:docs:bob",)] * 2


COLLECTIONS = "/api/v1/collections"
MANAGER = "/api/v1/search/cardmgr"
OTHER = {**CARD, "id": "66666666-6666-4666-8666-666666666666", "collection": {"id": "col_2"}}
ALL = {"collections": ["*"]}
A = (COLLECTION, MANAGER)
B = ("col_2", MANAGER)


@pytest.fixture
def multi(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    with pytest.raises(ConfigError):
        scan({}, scope=ALL)
    settings["username"] = "reader@example.org"
    settings["user_token"] = settings.pop("collection_token")
    primary = {COLLECTIONS: [CARD["collection"], OTHER["collection"]], A: [CARD], B: [OTHER]}
    del views[next(iter(views))]
    views["Basic " + b64encode(b"reader@example.org:primary").decode()] = primary
    alice, bob, _ = views.values()

    def source(known=None, scope=ALL, permissions="fixed"):
        return scan(known or {}, scope=scope, permissions=permissions)

    return source, primary, alice, bob, calls, settings


def changes(connector):
    return [row for batch in connector.content(None) for row in rows_to_json(batch.changes)]


def test_discovery(multi):
    source, primary, _, _, calls, settings = multi
    primary[A] += [PRIVATE, PUBLIC, ARCHIVED]
    primary[COLLECTIONS].append({"id": "col_hr"})
    scope = {**ALL, "exclude": ["col_hr"]}
    rows = changes(source(scope=scope))
    assert [(r["root_id"], r["metadata"]["project"]) for r in rows] == [
        (f"guru:card:{CARD['id']}", COLLECTION),
        (f"guru:card:{OTHER['id']}", "col_2"),
    ]
    assert [path for _, path in calls] == [COLLECTIONS, A, B]
    primary[COLLECTIONS] = (
        primary[COLLECTIONS],
        {"Link": f'<{settings["api_endpoint"]}{COLLECTIONS}?token=more>; rel="next"'},
    )
    primary[COLLECTIONS + "?token=more"] = [{"id": "col_3"}]
    primary["col_3", MANAGER] = [{**CARD, "id": COLLECTION, "collection": {"id": "col_3"}}]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    [added] = changes(source(known, scope))
    assert added["metadata"]["project"] == "col_3"
    named = {"collections": [COLLECTION, "col_2", "col_hr"], "exclude": ["col_hr"]}
    assert [r["root_id"] for r in changes(source(scope=named))] == [
        rows[0]["root_id"],
        f"guru:card:{PUBLIC['id']}",
        rows[1]["root_id"],
    ]


def test_uncertain_collections(multi):
    source, primary, _, _, calls, settings = multi
    known = {f"guru:card:{CARD['id']}": "published"}
    live = primary[COLLECTIONS]
    for listing, scope in (
        ([], ALL),
        (live, {"collections": [COLLECTION, "col_missing"]}),
        (live, {**ALL, "exclude": ["col_missing"]}),
        (live, {"collections": [COLLECTION], "exclude": [COLLECTION]}),
        (live * 2, ALL),
        ([{"id": None}], ALL),
        ([{**live[0], "partial": True}], ALL),
        ((live, {"Link": "<https://elsewhere.invalid/>"}), ALL),
        ((live, {"X-Total-Count": "3"}), ALL),
        ({"results": live}, ALL),
        (403, ALL),
    ):
        primary[COLLECTIONS] = listing
        for walk in (
            source(known, scope).content,
            source(known, scope).listing,
            source(known, scope, "sync").permissions,
        ):
            with pytest.raises(
                ValueError, match=r"guru_collection_mismatch|guru_pagination_invalid|http_failure"
            ):
                next(walk(None))
    assert {path for _, path in calls} == {COLLECTIONS}
    settings["profiles"].clear()
    with pytest.raises(ValueError, match="http_failure"):
        next(source(known, permissions="sync").permissions(None))


def test_partial_collection(multi):
    source, primary, _, _, calls, settings = multi
    known = {row["root_id"]: row["source_revision"] for row in changes(source())}
    first, second = known
    primary[B] = [{**OTHER, "id": COLLECTION}]
    for status, reason in ((403, "forbidden"), (500, "transient_failure")):
        primary[A] = status
        walk = source(known)
        added, removed = changes(walk)
        assert added["metadata"]["project"] == "col_2"
        assert removed["op"] == "delete" and removed["root_id"] == second
        assert walk._unread_counts() == {reason: 1}
        listing = next(source(known).listing(None))
        assert listing.complete and set(listing.root_ids) == {first, added["root_id"]}
    more = MANAGER + "?token=more"
    primary[A] = ([PRIVATE], {"Link": f'<{settings["api_endpoint"]}{more}>; rel="next"'})
    primary[COLLECTION, more] = 500
    with pytest.raises(ValueError, match="transient_failure"):
        next(source(known).content(None))
    primary[COLLECTIONS] = [OTHER["collection"]]
    primary[B] = []
    calls.clear()
    assert [row["root_id"] for row in changes(source(known)) if row["op"] == "delete"] == [
        first,
        second,
    ]
    assert [path for _, path in calls] == [COLLECTIONS, B] * 2


def test_collection_permissions(multi, monkeypatch):
    source, primary, alice, bob, _, _ = multi
    known = {row["root_id"]: row["source_revision"] for row in changes(source(permissions="sync"))}
    first = next(iter(alice))
    second = f"/api/v1/cards/{OTHER['id']}/extended"
    alice[second] = bob[first] = 403
    bob[second] = OTHER

    def grants():
        scope = {"collections": [COLLECTION, "col_2"]}
        return [g.readers for g in next(source(known, scope, "sync").permissions(None)).documents]

    assert grants() == [("usr:profile:docs:alice",), ("usr:profile:docs:bob",)]
    primary[B] = 403
    assert grants() == [("usr:profile:docs:alice",), ()]
    primary[B] = [OTHER]
    bob[first] = CARD
    assert grants() == [
        ("usr:profile:docs:alice", "usr:profile:docs:bob"),
        ("usr:profile:docs:bob",),
    ]
    bob[first] = 403
    primary[B] = 500
    walk = source(known, permissions="sync")
    [grant] = next(walk.permissions(None)).documents
    assert grant.root_id == f"guru:card:{CARD['id']}"
    assert grant.readers == ("usr:profile:docs:alice",)
    assert walk._unread_counts() == {"transient_failure": 1}
    assert not list(source(known, permissions="sync").members(None))
    monkeypatch.setattr(_http, "MAX_PAGES", 2)
    with pytest.raises(ValueError, match="request_limit"):
        grants()


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_reader_request_limit(multi, monkeypatch, kind):
    source, primary, alice, _, calls, _ = multi
    monkeypatch.setattr(_http, "MAX_PAGES", 5)
    primary[A] = [{**CARD, "id": f"22222222-2222-4222-8222-{i:012d}"} for i in range(7)]
    for card in [*primary[A], OTHER]:
        alice[f"/api/v1/cards/{card['id']}/extended"] = card
    known = {row["root_id"]: row["source_revision"] for row in changes(source(permissions="sync"))}
    assert len(known) == 8
    calls.clear()
    walk = source(known, permissions="sync")
    with pytest.raises(ValueError, match=r"^request_limit$"):
        next(walk.run(kind, None))
    assert [path for _, path in calls[:3]] == [COLLECTIONS, A, B]
    assert len(calls) == 3 + 5
