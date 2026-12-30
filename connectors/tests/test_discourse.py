"""Topic and category snapshots through the installed Discourse providers."""

import traceback
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft202012Validator
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import ConfigError, runtime, testkit
from fyrr_connectors.discourse.config import Scope, Settings
from fyrr_connectors.discourse_api.config import Settings as ApiSettings

LOGIN = {"api_key": {"env": "TEST_FORUM_KEY"}, "api_username": "forum_reader"}
KEY = "test-key-marker"
SESSION = {"current_user": {"username": "Forum_Reader", "staff": False}}
READ_ONLY = {"scopes": [{"resource": "global", "action": "read"}]}
STAMP = "2026-03-01T10:00:00Z"


def post(identity, **extra):
    return {
        "id": identity,
        "topic_id": 7,
        "post_number": identity - 10,
        "post_type": 1,
        "hidden": False,
        "user_deleted": False,
        "deleted_at": None,
        "updated_at": STAMP,
        "cooked": "<p>Čas &amp; 東京</p><script>private</script><p>🦊</p>",
        **extra,
    }


def topic(ids=(11,), **extra):
    return {
        "id": 7,
        "title": "Úvod",
        "archetype": "regular",
        "visible": True,
        "deleted_at": None,
        "posts_count": 1,  # Without the notes that the topic was closed or pinned.
        "post_stream": {"stream": ids, "posts": [post(11)]},
        **extra,
    }


def batch(*posts):
    return {"post_stream": {"posts": posts}}


@pytest.fixture
def forum(monkeypatch):
    monkeypatch.setenv("TEST_FORUM_KEY", KEY)
    calls = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            auth = ("Authorization", "Api-Key", "Api-Username", "Cookie")
            supplied = any(h in self.headers for h in auth)
            calls.append((url.path, parse_qs(url.query), supplied))
            if supplied and (
                self.headers.get("Api-Key") != KEY
                or self.headers.get("Api-Username") != LOGIN["api_username"]
                or "Authorization" in self.headers
                or "Cookie" in self.headers
            ):
                return self.send_json(403, {})
            if replies:
                reply = replies.pop(0)
                if reply is None:
                    self.close_connection = True
                    return
                if isinstance(reply, tuple):
                    return self.send_json(302, {}, {"Location": reply[0]})
                if isinstance(reply, int):
                    return self.send_json(reply, {})
                self.send_json(200, reply, {"Set-Cookie": "session=test; Path=/"})
            else:
                self.send_json(400, {})

    with Serving(Handler) as server:

        def run(kind, *responses, ids=(7,), categories=None):
            replies[:] = responses
            return testkit.run_sync(
                "discourse",
                kind,
                settings={"api_endpoint": server.endpoint},
                scope={"topic_ids": list(ids)}
                if categories is None
                else {"categories": categories},
                limits=SMALL_GROUP,
                readers=["grp:research"],
            )

        yield run, calls, server.endpoint, replies


def test_selected_topics(forum, monkeypatch):
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    run, calls, origin, _ = forum
    first = topic(list(range(11, 33)))
    middle = batch(
        post(12, hidden=True),
        post(13, deleted_at=STAMP),
        post(14, user_deleted=True),
        post(15, post_type=4),
        *(post(i, post_type=3) for i in range(16, 32)),
    )
    last = batch(post(32, post_number=25, cooked="<p>Odpověď</p>"))
    other = topic([44], id=8, post_stream={"stream": [44], "posts": [post(44, topic_id=8)]})
    result = run("content", first, middle, last, other, ids=(7, 8))
    opening, reply, second = result.documents[0]["body"]["changes"]
    assert opening["root_id"] == "discourse:post:11"
    assert opening["readers"] == ["grp:research"]
    assert opening["sections"][0]["text"] == "Úvod\n\nČas & 東京\n🦊"
    assert reply["root_id"] == "discourse:post:32"
    assert reply["sections"][0]["text"] == "Úvod\n\nOdpověď"
    assert reply["metadata"] == {
        "source_uri": origin + "/t/-/7/25",
        "source_type": "discourse-post",
        "title": "Úvod",
        "updated_at": STAMP,
        "labels": [],
    }
    assert second["root_id"] == "discourse:post:44"
    assert calls == [
        ("/t/7.json", {}, False),
        ("/t/7/posts.json", {"post_ids[]": list(map(str, range(12, 32)))}, False),
        ("/t/7/posts.json", {"post_ids[]": ["32"]}, False),
        ("/t/8.json", {}, False),
    ]
    listing = run("reconcile", first, middle, last, first, middle, last).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [opening["root_id"], reply["root_id"]]

    conflict = topic(
        id=8, post_stream={"stream": [11], "posts": [post(11, topic_id=8, hidden=True)]}
    )
    with pytest.raises(ValueError, match="discourse_topic_invalid"):
        run("reconcile", topic(), conflict, topic(), conflict, ids=(7, 8))


@pytest.mark.parametrize(
    "responses",
    [
        [topic(archetype="private_message")],
        [topic(visible=False)],
        [topic(deleted_at=STAMP)],
        [topic(id=8)],
        [topic([11, 11])],
        [topic([11, True])],
        [topic(post_stream={"posts": [post(11)]})],
        [topic([11, 12]), batch()],
        [topic([11, 12]), batch(post(13))],
        [topic([11, 12, 13]), batch(post(12), post(12, hidden=True))],
        [topic([11, 12]), batch(post(12, topic_id=8))],
        [topic([11, 12]), {**batch(post(12)), "errors": ["incomplete"]}],
        [topic([11, 12]), {"post_stream": {"posts": [post(12)], "truncated": True}}],
        [topic([11, 12]), batch(post(12, partial=True))],
    ],
)
def test_incomplete_listing_fails(forum, responses):
    run, _, _, _ = forum
    with pytest.raises(ValueError, match=r"^discourse_(topic|stream|post)_invalid$"):
        run("reconcile", *responses, *responses)


def test_unreadable_topic(forum):
    run, _, _, _ = forum
    ids = (7, 8, 9)
    last = topic(id=9, post_stream={"stream": [44], "posts": [post(44, topic_id=9)]})
    for status in (401, 429):
        with pytest.raises(ValueError, match=r"^(http_failure|rate_header_invalid)$"):
            run("content", topic(), status, last, ids=ids)
    hidden = topic(
        id=8, visible=False, post_stream={"stream": [33], "posts": [post(33, topic_id=8)]}
    )
    for failure in (301, 403, 404, 410, hidden, {"id": 8, "visible": False}):
        pages = [topic(), failure, last]
        rows = run("content", *pages, ids=ids).documents[0]["body"]["changes"]
        assert [r["sections"][0]["text"] == "\0" for r in rows] == [False, True, False]
        assert not run("reconcile", *pages, *pages, ids=ids).documents[0]["body"]["complete"]
    with pytest.raises(ValueError, match=r"^discourse_topic_invalid$"):
        run("content", 404)
    for failure in (
        403,
        batch(post(12, cooked=None)),
        batch(post(12, hidden=None)),
        batch(post(12, deleted_at="bad date")),
        batch(post(12, updated_at="bad")),
    ):
        rows = run("content", topic([11, 12]), failure).documents[0]["body"]["changes"]
        assert rows[1]["root_id"] == "discourse:post:12" and rows[1]["sections"][0]["text"] == "\0"


@pytest.mark.parametrize(
    "change",
    [
        {"id": 55},
        {"truncated": True},
        {"post_stream": {"stream": [33, 33], "posts": [post(33, topic_id=8)]}},
        {"post_stream": {"stream": [33], "posts": [post(34, topic_id=8)]}},
    ],
)
def test_hidden_topic_must_be_consistent(forum, change):
    run, _, _, _ = forum
    hidden = topic(
        id=8, visible=False, post_stream={"stream": [33], "posts": [post(33, topic_id=8)]}
    )
    with pytest.raises(ValueError, match=r"^discourse_(topic|stream|post)_invalid$"):
        run("content", topic(), hidden | change, ids=(7, 8))


@oversized
def test_all_quarantined(forum, body):
    run, _, _, _ = forum
    with pytest.raises(ValueError, match="discourse_topic_invalid"):
        run("content", topic(title=body), 404, ids=(7, 8))


def test_configuration(forum):
    origin = {"api_endpoint": "https://example.org"}
    api = testkit.check_provider("discourse-api")
    public = testkit.check_provider("discourse")
    assert api["connection_types"] == ["fixed"]
    for scope in (ALL, {"topic_ids": [7]}):
        testkit.check_config(api, origin | LOGIN, scope)
        testkit.check_config(public, origin, scope)
        with pytest.raises(AssertionError, match="settings"):
            testkit.check_config(public, origin | LOGIN, scope)
    for invalid in (origin, origin | LOGIN | {"api_key": KEY}):
        with pytest.raises(AssertionError, match="settings"):
            testkit.check_config(api, invalid, ALL)
    with pytest.raises(ConfigError, match="api_key"):
        ApiSettings.parse(origin | LOGIN | {"api_key": KEY})
    for username in ("user\r\nHeader: value", "a\n"):
        with pytest.raises(ConfigError, match="api_username"):
            ApiSettings.parse(origin | LOGIN | {"api_username": username})
    with pytest.raises(ValueError, match=r"^fixed_readers_required$"):
        _source(forum, [], {}, ALL, login=True)

    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({"api_endpoint": "https://user:pass@example.org"})
    for ids in ([], [7, 7], [0], [True], [2**63], list(range(1, 258))):
        with pytest.raises(ConfigError, match="topic_ids"):
            Scope.parse({"topic_ids": ids})

    schema = Draft202012Validator(Scope.json_schema())
    assert schema.is_valid({"topic_ids": [7]}) and schema.is_valid({"categories": ["*"]})
    for scope in ({}, {"topic_ids": [7], "categories": ["*"]}):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError, match="exactly one"):
            Scope.parse(scope)
    for paths in ([], [""], ["a", "a"], ["*", "a"], ["docs/*"], ["/a"], ["a//b"], ["a "], [1]):
        with pytest.raises(ConfigError, match="categories"):
            Scope.parse({"categories": paths})


def _source(forum, pages, known, scope, *, login=False, permissions="sync"):
    _, _, origin, replies = forum
    replies[:] = pages
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        {
            "source_id": "forum",
            "provider": "discourse-api" if login else "discourse",
            "permissions": permissions,
            "readers": ["grp:research"] if permissions == "fixed" else [],
            "settings": {"api_endpoint": origin, **(LOGIN if login else {})},
            "scope": scope,
            "limits": asdict(testkit.DEFAULT_LIMITS),
        },
        revision_view=(
            lambda roots: {key: known[key] for key in roots},
            lambda: next(chunks, []),
        ),
    )


def test_public_revisions(forum):
    _, calls, _, replies = forum

    def source(pages, known, ids=(7,)):
        return _source(forum, pages, known, {"topic_ids": list(ids)})

    first = topic([11, 12])
    views = {
        "original": [first, batch(post(12))],
        "edited": [first, batch(post(12, cooked="<p>Edited</p>"))],
        "hidden": [first, batch(post(12, hidden=True))],
        "malformed": [first, batch(post(12, cooked="<template>incomplete"))],
        "partial": [first, batch()],
        "unlisted": [topic(visible=False)],
    }
    opening, reply = "discourse:post:11", "discourse:post:12"
    indexed = {}
    for state in ("original", "edited"):
        rows = next(source(views[state], {}).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        indexed[state] = {row["root_id"]: row["source_revision"] for row in rows}

    def visible(view, published):
        if view in ("partial", "unlisted"):
            return set()
        return {opening, reply} if view == published else {opening}

    for published, left, right in product(indexed, views, views):
        known = indexed[published]
        scan = source(views[left] + views[right], known)
        shown = visible(left, published), visible(right, published)
        # The visitor may have one document less, but not lose all of them in one pass.
        if any(shown) != all(shown):
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(scan.permissions(None))
        else:
            grants = next(scan.permissions(None)).documents
            assert [grant.root_id for grant in grants] == [opening, reply]
            for grant in grants:
                allowed = grant.root_id in shown[0] & shown[1]
                assert grant.readers == (("usr:public:forum",) if allowed else ())
                proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
                assert grant.permission_revision.startswith(proof) == allowed
        assert not replies

    known = indexed["original"]
    for state, users in (("original", ["public:forum"]), ("partial", [])):
        members = next(source(views[state] * 2, known).members(None))
        assert [user.id for user in members.users] == users
    assert not any(auth for _, _, auth in calls)

    scan = source([topic(), 404], known, (7, 8))
    [held] = [row for part in scan.content(None) for row in part.changes.to_pylist()]
    assert held["sections"][0]["text"] == "\0"
    [change] = next(source([topic(), topic()], known).content(None)).changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", reply)


def category(identity, slug, **extra):
    return {"id": identity, "slug": slug, "read_restricted": False, **extra}


def catalog(*rows):
    return {"category_list": {"categories": rows}}


def latest(identity, category_id=1, **extra):
    return post(identity, category_id=category_id, topic_title="Úvod", truncated=True) | extra


def page(*posts):
    return {"latest_posts": posts}


ALL = {"categories": ["*"]}
FORUM = [catalog(category(1, "support"), category(2, "staff", read_restricted=True)), catalog()]


def test_forum_posts(forum):
    _, calls, _, replies = forum

    def changes(pages, known, scope=ALL):
        scan = _source(forum, pages, known, scope)
        return [row for part in scan.content(None) for row in part.changes.to_pylist()]

    [opening] = changes([topic()], {}, {"topic_ids": [7]})
    assert calls.pop() == ("/t/7.json", {}, False)
    first = page(
        latest(61, 2),
        latest(60, archetype="private_message"),
        latest(59, topic_archetype="private_message"),
        *(latest(i, hidden=True) for i in range(58, 11, -1)),
    )
    original = [*FORUM, first, page(latest(11)), page()]
    assert changes(original, {}) == [opening]
    assert calls == [
        ("/categories.json", {"include_subcategories": ["true"]}, False),
        ("/categories.json", {"include_subcategories": ["true"], "page": ["2"]}, False),
        ("/posts.json", {}, False),
        ("/posts.json", {"before": ["12"]}, False),
        ("/posts.json", {"before": ["11"]}, False),
    ]

    known = {opening["root_id"]: opening["source_revision"]}
    new = latest(72, topic_id=9, topic_title="新しい")
    added = [*FORUM, page(new, latest(11)), page()]
    [change] = changes(added, known)
    assert change["root_id"] == "discourse:post:72" and change["title"] == "新しい"
    known[change["root_id"]] = change["source_revision"]

    moved = [*FORUM, page(new, latest(11, 2)), page()]
    assert not changes(moved + added, known)
    [deleted] = changes(moved * 2, known)
    assert (deleted["op"], deleted["root_id"]) == ("delete", opening["root_id"])
    assert not replies
    listing = next(_source(forum, moved * 2, known, ALL).listing(None))
    assert listing.complete and list(listing.root_ids) == [change["root_id"]]


def test_category_paths(forum):
    run, calls, _, _ = forum
    tree = catalog(
        category(1, "support", subcategory_ids=[2, 3], subcategory_list=[category(2, "help")]),
        *(category(i, f"category-{i}") for i in range(10, 28)),
    )
    more = catalog(
        category(5, "docs", subcategory_list=[category(6, "internal", read_restricted=True)]),
    )
    children = catalog(
        category(2, "help", parent_category_id=1, subcategory_list=[category(4, "návody")]),
        category(3, "staff", parent_category_id=1, read_restricted=True),
    )
    posts = page(*(latest(i + 10, i) for i in range(6, 0, -1)))
    pages = [tree, more, catalog(), children, catalog(), posts, page()]
    for paths, expected in (
        (["support", "docs/internal"], [6, 4, 2, 1]),
        (["support/help"], [4, 2]),
        (["*"], [5, 4, 2, 1]),
    ):
        result = run("content", *pages, categories=paths)
        rows = result.documents[0]["body"]["changes"]
        assert [row["root_id"] for row in rows] == [f"discourse:post:{i + 10}" for i in expected]
    assert calls[1][1]["page"] == ["2"]
    assert calls[2][1]["page"] == ["3"]
    assert calls[3][1]["parent_category_id"] == ["1"]
    with pytest.raises(ConfigError, match="unknown category"):
        run("content", *pages, categories=["support", "docs/typo"])


def test_unlisted_uncategorized(forum):
    _, calls, _, replies = forum
    site = {"uncategorized_category_id": 8}
    uncategorized = category(8, "uncategorized")
    feed = [
        catalog(category(3, "general")),
        catalog(),
        page(latest(13, 8), latest(12, 3), latest(11, 8)),
    ]
    pages = [*feed, site | {"categories": [uncategorized]}, page()]
    for scope, expected in ((ALL, [13, 12, 11]), ({"categories": ["general"]}, [12])):
        scan = _source(forum, pages, {}, scope)
        rows = next(scan.content(None)).changes.to_pylist()
        assert [row["root_id"] for row in rows] == [f"discourse:post:{i}" for i in expected]
        assert calls[-2] == ("/site.json", {}, False)
        assert not replies
        known = {row["root_id"]: row["source_revision"] for row in rows}
        grants = next(_source(forum, pages * 2, known, scope).permissions(None)).documents
        assert {grant.root_id for grant in grants if grant.readers} == known.keys()

    for restricted in (False, True):
        detail = {"category": uncategorized | {"read_restricted": restricted}}
        scan = _source(forum, [*feed, site, detail, page()], {}, ALL)
        rows = next(scan.content(None)).changes.to_pylist()
        assert calls[-2] == ("/c/8/show.json", {}, False)
        assert len(rows) == (1 if restricted else 3)


def test_empty_slug(forum):
    run, _, _, _ = forum
    pages = [
        catalog(category(3, "general"), category(5, "")),
        catalog(),
        page(latest(12, 5), latest(11, 3)),
        page(),
    ]
    for path, expected in (("*", [12, 11]), ("general", [11]), ("5-category", [12])):
        result = run("content", *pages, categories=[path])
        rows = result.documents[0]["body"]["changes"]
        assert [row["root_id"] for row in rows] == [f"discourse:post:{i}" for i in expected]


def test_uncertain_forum_never_deletes(forum):
    known = {"discourse:post:11": "old"}
    missing = [*FORUM, page(latest(12, 2)), page()]
    for failure in (
        [catalog()],
        [catalog({"id": 1, "slug": "support"})],
        [catalog(category(1, "support", read_restricted=0))],
        [catalog({"id": 1, "read_restricted": False})],
        [catalog(category(1, None))],
        [FORUM[0], FORUM[0]],
        [catalog(category(1, "support", subcategory_ids=[2])), catalog(), catalog()],
        [
            catalog(
                category(1, "support", subcategory_count=2),
                category(2, "staff", parent_category_id=1, read_restricted=True),
            ),
            catalog(),
            catalog(category(2, "staff"), category(3, "other")),
            catalog(),
        ],
        [*FORUM, page()],
        [*FORUM, page(latest(12, 2)), 403],
        [*FORUM, page(latest(12, 2)), {**page(), "partial": True}],
        [*FORUM, page(latest(12, 2)), page(latest(12, 2)), page()],
        [*FORUM, page(latest(12, 2), latest(13, 2))],
        [*FORUM, page(latest(12, 99)), {"uncategorized_category_id": 8}],
        [*FORUM, page(latest(12, 8)), {"uncategorized_category_id": 8, "categories": [{"id": 8}]}],
    ):
        code = "http_failure" if failure[-1] == 403 else "invalid_page"
        scan = _source(forum, missing + failure, known, ALL)
        with pytest.raises(ValueError, match=code):
            for part in scan.content(None):
                assert all(row["op"] != "delete" for row in part.changes.to_pylist())
        with pytest.raises(ValueError, match=code):
            next(_source(forum, missing + failure, known, ALL).listing(None))


def test_login_required(forum):
    run, calls, _, _ = forum
    [public] = run("content", topic()).documents[0]["body"]["changes"]
    calls.clear()
    tree = catalog(
        category(1, "docs"),
        category(2, "internal", parent_category_id=1, read_restricted=True),
        category(3, "team", parent_category_id=2, read_restricted=True),
        category(4, "help", parent_category_id=2),
    )
    posts = page(*(latest(i + 10, i) for i in range(4, 0, -1)))
    for scope, pages, expected in (
        ({"topic_ids": [7]}, [topic([11, 12]), batch(post(12))], [11, 12]),
        (ALL, [tree, catalog(), posts, page()], [11]),
        ({"categories": ["docs"]}, [tree, catalog(), posts, page()], [11]),
        ({"categories": ["docs/internal"]}, [tree, catalog(), posts, page()], [14, 13, 12]),
    ):
        scan = _source(
            forum, [SESSION, READ_ONLY, *pages], {}, scope, login=True, permissions="fixed"
        )
        rows = next(scan.content(None)).changes.to_pylist()
        assert [row["root_id"] for row in rows] == [f"discourse:post:{i}" for i in expected]
        if 11 in expected:
            assert rows[0]["source_revision"] == public["source_revision"]
        assert all(row["readers"] == ["grp:research"] for row in rows)
        assert calls[:2] == [
            ("/session/current.json", {}, True),
            ("/session/scopes.json", {}, True),
        ]
        assert all(auth for _, _, auth in calls)
        assert KEY not in str(calls) and LOGIN["api_username"] not in str(calls)
        calls.clear()


def test_failed_login_never_deletes(forum, monkeypatch, caplog):
    _, calls, _, _ = forum
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    known = {"discourse:post:99": "old"}
    redirected = []

    class Target(JsonHandler):
        def do_GET(self):
            redirected.append(True)
            self.send_json(200, topic())

    with Serving(Target) as target:
        for failure, code in (
            ([403], "http_failure"),
            ([topic()], "discourse_login_invalid"),
            ([{"current_user": {"username": "other", "staff": False}}], "discourse_login_invalid"),
            (
                [{"current_user": {"username": "forum_reader", "staff": True}}],
                "discourse_login_invalid",
            ),
            ([SESSION, {"scopes": []}], "discourse_login_invalid"),
            ([SESSION, READ_ONLY, 401], "http_failure"),
            ([SESSION, READ_ONLY, (target.endpoint,)], "http_failure"),
            ([SESSION, READ_ONLY, topic([11, 12]), 403], "http_failure"),
            ([SESSION, READ_ONLY, b"login required"], "response_invalid"),
            ([SESSION, READ_ONLY, *([None] * 6)], "transport_failure"),
            (
                [SESSION, READ_ONLY, {"errors": [KEY, LOGIN["api_username"]]}],
                "discourse_topic_invalid",
            ),
        ):
            scan = _source(
                forum,
                [SESSION, READ_ONLY, topic(), *failure],
                known,
                {"topic_ids": [7]},
                login=True,
                permissions="fixed",
            )
            with pytest.raises(ValueError, match=f"^{code}$") as error:
                for part in scan.content(None):
                    assert all(row["op"] != "delete" for row in part.changes.to_pylist())
            trace = "".join(traceback.format_exception(error.value))
            for marker in (KEY, LOGIN["api_username"]):
                assert marker not in trace + caplog.text + str(calls)
            assert all(auth for _, _, auth in calls)
        assert not redirected

    calls.clear()
    monkeypatch.setenv("TEST_FORUM_KEY", KEY + "\n")
    scan = _source(forum, [], known, ALL, login=True, permissions="fixed")
    with pytest.raises(ValueError, match=r"^discourse_login_invalid$") as error:
        next(scan.content(None))
    assert not calls and KEY not in "".join(traceback.format_exception(error.value))
