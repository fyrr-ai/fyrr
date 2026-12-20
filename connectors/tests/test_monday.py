"""monday.com GraphQL requests and Arrow output through the installed provider."""

import json
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.monday.config import Scope

SCOPE = {"board_id": 42, "column_ids": ["notes", "owner"]}
NOTES = {"id": "notes", "type": "long_text", "text": "修正 🦊"}
OWNER = {"id": "owner", "type": "text", "text": "Ada"}
ITEM = {
    "id": "7",
    "state": "active",
    "board": {"id": "42"},
    "name": "Přehled",
    "url": "https://fyrr.monday.com/boards/42/pulses/7",
    "updated_at": "2026-03-01T10:00:00Z",
    "column_values": [OWNER, NOTES],
}
SECOND = {
    **ITEM,
    "id": "8",
    "url": "https://fyrr.monday.com/boards/42/pulses/8",
    "column_values": [OWNER, {**NOTES, "text": None}],
}


def board(*items, cursor=None, **changes):
    data = {
        "id": "42",
        "state": "active",
        "items_count": len(items),
        "items_page": {"cursor": cursor, "items": items},
        **changes,
    }
    return {"data": {"boards": [data]}}


def more(*items, cursor=None):
    return {"data": {"next_items_page": {"cursor": cursor, "items": items}}}


FIRST = board(ITEM, items_count=2, cursor="more+/=")
LAST = more(SECOND)
PARTIAL = {**LAST, "errors": [{"message": "denied"}]}


@pytest.fixture
def monday(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_MONDAY", "primary")
    calls = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_POST(self):
            body = json.loads(self.read_body())
            calls.append((self.headers.get("Authorization"), body["variables"]))
            query = body["query"]
            if (
                self.path != "/v2"
                or self.headers.get("API-Version") != "2026-10"
                or not query.startswith("query ")
                or "column_values(ids: $columns) { id type text }" not in query
                or not replies
            ):
                return self.send_json(400, {})
            if "cursor" in body["variables"]:
                if "next_items_page(cursor: $cursor, limit: 100)" not in query:
                    return self.send_json(400, {})
            elif "boards(ids: $boards)" not in query or "items_count" not in query:
                return self.send_json(400, {})
            self.send_json(200, replies.pop(0))

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "api_token": {"env": "FYRR_TEST_MONDAY"}}

        def sync(kind, *pages):
            replies.extend(pages)
            return testkit.run_sync(
                "monday", kind, scope=SCOPE, settings=settings, readers=["grp:team"]
            )

        yield sync, calls, settings, replies


def test_board_columns(monday):
    sync, calls, *_ = monday
    first, second = sync("content", FIRST, LAST).documents[0]["body"]["changes"]
    assert first["root_id"] == "monday:board:42:item:7"
    assert first["sections"][0]["text"] == "Přehled\n\n修正 🦊\nAda"
    assert second["sections"][0]["text"] == "Přehled\n\nAda"
    assert first["readers"] == second["readers"] == ["grp:team"]
    assert second["metadata"]["source_uri"].endswith("/boards/42/pulses/8")
    assert calls == [
        ("primary", {"columns": ["notes", "owner"], "boards": ["42"]}),
        ("primary", {"columns": ["notes", "owner"], "cursor": "more+/="}),
    ]
    result = sync("reconcile", board(), board()).documents[-1]["body"]
    assert result["complete"] and result["root_ids"] == []


@pytest.mark.parametrize(
    ("pages", "reason"),
    [
        ([FIRST, PARTIAL], "graphql"),
        ([{**board(), "error_code": "denied"}], "graphql"),
        ([{**board(), "error_message": "denied"}], "graphql"),
        ([{"data": {"boards": []}}], "board"),
        ([board(id="43")], "board"),
        ([board(state="archived")], "board"),
        ([board(ITEM, items_count=True)], "board"),
        ([board(ITEM, items_count=2)], "pagination"),
        ([board(ITEM, items_count=0)], "pagination"),
        ([board(ITEM, cursor="more")], "pagination"),
        ([board(cursor="more", items_count=1)], "pagination"),
        ([board(ITEM, cursor=" ", items_count=2)], "pagination"),
        ([board(ITEM, cursor="a" * 8193, items_count=2)], "pagination"),
        ([board(*([ITEM] * 101))], "pagination"),
        ([board(ITEM, cursor="a", items_count=3), more(SECOND, cursor="a")], "pagination"),
        ([board({**ITEM, "board": {"id": "43"}})], "item"),
        ([board({**ITEM, "state": "archived"})], "item"),
        ([board({**ITEM, "url": SECOND["url"]})], "item"),
        ([board({**ITEM, "updated_at": "2026-03-01"})], "item"),
        *[
            ([board({**ITEM, "column_values": columns})], "columns")
            for columns in (
                [OWNER],
                [OWNER, NOTES, NOTES],
                [OWNER, {**NOTES, "id": "other"}],
                [OWNER, {**NOTES, "type": "mirror"}],
                [OWNER, {"id": "notes", "type": "text"}],
                [OWNER, {**NOTES, "text": False}],
            )
        ],
    ],
)
def test_board_failures(monday, pages, reason):
    sync, *_ = monday
    with pytest.raises(ValueError, match=f"^monday_{reason}_invalid$"):
        sync("reconcile", *pages)


def test_board_scope():
    for ids in (["notes", "notes"], ["display name"]):
        with pytest.raises(ConfigError, match=r"scope\.column_ids"):
            Scope.parse({**SCOPE, "column_ids": ids})


def test_delegated_items(monday, monkeypatch):
    _, calls, settings, replies = monday
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_MONDAY_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "api_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "plans",
        "provider": "monday",
        "permissions": "sync",
        "settings": settings,
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    replies.append(board(ITEM))
    [content] = runtime.open_connector(source).content(None)
    [row] = content.changes.to_pylist()
    assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    revision = row["source_revision"]

    def scan(published=revision):
        pages = iter([[(row["root_id"], published)]])
        return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

    views = {
        "same": [board(ITEM)],
        "absent": [board()],
        "hidden": [board({**ITEM, "column_values": [OWNER]})],
        "redacted": [board({**ITEM, "column_values": [OWNER, {**NOTES, "text": None}]})],
        "partial": [FIRST, PARTIAL],
    }
    for alice, bob, published in product(views, views, (revision, "older")):
        calls.clear()
        replies.extend([board(ITEM), *views[alice], *views[bob]] * 2)
        [grant] = next(scan(published).permissions(None)).documents
        expected = tuple(
            f"usr:profile:plans:{user}"
            for user, view in (("alice", alice), ("bob", bob))
            if view == "same" and published == revision
        )
        assert grant.root_id == row["root_id"]
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)
        assert [auth for auth, _ in calls] == (
            ["primary"] + ["alice"] * len(views[alice]) + ["bob"] * len(views[bob])
        ) * 2

    replies.extend([board(ITEM), board(ITEM), FIRST, PARTIAL] * 2)
    assert [user.id for user in next(scan().members(None)).users] == ["profile:plans:alice"]
    replies.extend([board(ITEM), board(ITEM), board(), board(ITEM), board(), board()])
    with pytest.raises(ValueError, match="unstable_permissions"):
        next(scan().permissions(None))
    replies.extend([FIRST, PARTIAL])
    with pytest.raises(ValueError, match="monday_graphql_invalid"):
        next(scan().permissions(None))

    calls.clear()
    with monkeypatch.context() as patch:
        patch.delitem(profiles[0], "api_token")
        with pytest.raises(ConfigError, match="api_token"):
            scan()
    for shared in ("FYRR_TEST_MONDAY", "FYRR_TEST_MONDAY_BOB"):
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["api_token"], "env", shared)
            with pytest.raises(ConfigError, match="dedicated token"):
                scan()
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_MONDAY_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan().permissions(None))
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan()
    assert not calls
