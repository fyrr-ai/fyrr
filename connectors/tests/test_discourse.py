"""Public topic snapshots through the installed Discourse provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import ConfigError, runtime, testkit
from fyrr_connectors.discourse.config import Scope, Settings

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
def forum():
    calls = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            auth = ("Authorization", "Api-Key", "Api-Username", "Cookie")
            calls.append((url.path, parse_qs(url.query), any(h in self.headers for h in auth)))
            if replies:
                reply = replies.pop(0)
                if isinstance(reply, int):
                    return self.send_json(reply, {})
                self.send_json(200, reply, {"Set-Cookie": "session=test; Path=/"})
            else:
                self.send_json(400, {})

    with Serving(Handler) as server:

        def run(kind, *responses, ids=(7,)):
            replies[:] = responses
            return testkit.run_sync(
                "discourse",
                kind,
                settings={"api_endpoint": server.endpoint},
                scope={"topic_ids": list(ids)},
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


def test_configuration():
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({"api_endpoint": "https://user:pass@example.org"})
    for ids in ([], [7, 7], [0], [True], [2**63], list(range(1, 258))):
        with pytest.raises(ConfigError, match="topic_ids"):
            Scope.parse({"topic_ids": ids})


def test_public_revisions(forum):
    _, calls, origin, replies = forum

    def source(pages, known, ids=(7,)):
        replies[:] = pages
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {
                "source_id": "forum",
                "provider": "discourse",
                "permissions": "sync",
                "settings": {"api_endpoint": origin},
                "scope": {"topic_ids": list(ids)},
                "limits": asdict(testkit.DEFAULT_LIMITS),
            },
            revision_view=(
                lambda roots: {key: known[key] for key in roots},
                lambda: next(chunks, []),
            ),
        )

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
