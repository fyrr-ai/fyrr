"""Google Chat space checks and messages through the installed provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.google_chat.config import Scope

NAME = "spaces/AAAA"
SPACE = {
    "name": NAME,
    "spaceType": "SPACE",
    "spaceHistoryState": "HISTORY_ON",
    "displayName": "Vývoj",
}
MESSAGE = {
    "name": NAME + "/messages/BBB.CCC",
    "text": "Tým 🦊",
    "createTime": "2026-03-01T10:00:00Z",
    "lastUpdateTime": "2026-03-01T11:00:00Z",
}


def _space():
    space = SPACE.copy()
    first = {"messages": [], "nextPageToken": "a+b"}
    last = {"messages": [MESSAGE]}

    views = {"Bearer synthetic": (space, first, last)}
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": len(calls)})

        def do_GET(self):
            url = urlsplit(self.path)
            auth = self.headers.get("Authorization")
            calls.append(auth)
            if auth not in views:
                return self.send_json(401, {})
            space, first, last = views[auth]
            if url.path == "/v1/" + NAME:
                return self.send_json(200, space)
            query = parse_qs(url.query)
            token = query.pop("pageToken", [])
            if (
                url.path != "/v1/" + NAME + "/messages"
                or token not in ([], ["a+b"])
                or query != {"showDeleted": ["false"], "pageSize": ["100"]}
            ):
                return self.send_json(400, {})
            page = last if token else first
            self.send_json(429 if page.pop("limited", False) else 200, page)

    return Serving(Handler), views, calls


@pytest.fixture
def chat(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CHAT", "synthetic")
    server, views, calls = _space()
    with server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_TEST_CHAT"}}
        yield settings, views, calls


def fixed(settings, kind="reconcile"):
    return testkit.run_sync(
        "google-chat", kind, settings=settings, scope={"space_id": "AAAA"}
    ).documents[-1]["body"]


def test_space_messages(chat, monkeypatch):
    settings, views, _ = chat
    _, first, _ = views["Bearer synthetic"]
    first["messages"] = [
        {**MESSAGE, "name": f"{NAME}/messages/{index}", **extra}
        for index, extra in enumerate(
            (
                {"privateMessageViewer": {"name": "users/1"}},
                {"deleteTime": "2026-03-02T01:00:00Z"},
                {"deletionMetadata": {}},
                {"text": "", "cardsV2": [{"cardId": "hidden"}]},
            )
        )
    ]
    [message] = fixed(settings, "content")["changes"]
    assert message["root_id"] == "google-chat:AAAA:BBB.CCC"
    assert message["readers"] == ["grp:testkit"]
    assert message["sections"] == [{"text": "Vývoj\n\nTým 🦊"}]
    assert message["metadata"] == {
        "source_type": "google-chat-message",
        "source_uri": settings["api_endpoint"] + "/v1/" + MESSAGE["name"],
        "title": "Vývoj",
        "project": "AAAA",
        "updated_at": MESSAGE["lastUpdateTime"],
        "labels": [],
    }
    waits: list[float] = []
    monkeypatch.setattr("time.sleep", waits.append)
    first["limited"] = True
    result = fixed(settings)
    assert result["complete"] and result["root_ids"] == [message["root_id"]] and waits == [4]
    first.clear()
    assert fixed(settings)["root_ids"] == []


def test_refuse_nonpersistent_and_unrelated_spaces(chat):
    settings, views, calls = chat
    space, _, _ = views["Bearer synthetic"]
    for invalid in ("", "AAAA/messages/x", "AAAA\n", ".."):
        with pytest.raises(ConfigError, match="space_id"):
            Scope.parse({"space_id": invalid})
    for change in (
        {"name": "spaces/other"},
        {"spaceType": "DIRECT_MESSAGE"},
        {"spaceType": "GROUP_CHAT"},
        {"displayName": " "},
        {"spaceHistoryState": "HISTORY_OFF"},
    ):
        calls.clear()
        space.update(SPACE | change)
        with pytest.raises(ValueError, match="google_chat_space_invalid"):
            fixed(settings)
        assert calls == ["Bearer synthetic"]


def test_reject_incomplete_page(chat):
    settings, views, _ = chat
    _, first, last = views["Bearer synthetic"]
    first["messages"] = [MESSAGE]
    page: dict
    for page in (
        {},
        {"error": {}},
        {"messages": [], "partial": True},
        {"messages": [], "nextPageToken": " "},
        {"messages": [None]},
        {"messages": [], "nextPageToken": "a+b"},
        {"messages": [], "nextPageToken": None},
    ):
        last.clear()
        last.update(page)
        with pytest.raises(ValueError, match="google_chat_page_invalid"):
            fixed(settings)


def test_refuse_malformed_or_unrelated_messages(chat):
    settings, views, _ = chat
    _, first, last = views["Bearer synthetic"]
    for change in (
        {"name": "spaces/other/messages/abc"},
        {"space": {"name": "spaces/other"}},
        {"name": "spaces/AAAA/messages/../other"},
        {"lastUpdateTime": "2026-03-01"},
        {"createTime": "2026-03-02T11:00:00Z"},
        {"text": None},
        {"space": {"spaceHistoryState": "HISTORY_OFF"}},
    ):
        last["messages"] = [MESSAGE | change]
        with pytest.raises(ValueError, match="google_chat_message_invalid"):
            fixed(settings)
    first["messages"] = [{**MESSAGE, "privateMessageViewer": {}}]
    last["messages"] = [MESSAGE]
    with pytest.raises(ValueError, match="google_chat_message_invalid"):
        fixed(settings)


@pytest.fixture
def delegated(chat, monkeypatch):
    settings, views, calls = chat
    settings["profiles"] = []
    for user in ("alice", "bob"):
        env = f"FYRR_TEST_CHAT_{user.upper()}"
        monkeypatch.setenv(env, user)
        settings["profiles"].append({"user_id": user, "access_token": {"env": env}})
    source = {
        "source_id": "team",
        "provider": "google-chat",
        "permissions": "sync",
        "settings": settings,
        "scope": {"space_id": "AAAA"},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    return scan, settings, views, calls


def test_delegated_messages(delegated):
    scan, settings, views, calls = delegated
    _, first, last = views["Bearer synthetic"]
    first["messages"] = [
        {"name": NAME + "/messages/abc", "text": "東京", "createTime": MESSAGE["createTime"]}
    ]
    full = SPACE, first, last
    pages = {
        "full": full,
        "edited": (SPACE, first, {"messages": [{**MESSAGE, "text": "Edited"}]}),
        "private": (SPACE, first, {"messages": [{**MESSAGE, "privateMessageViewer": {}}]}),
        "empty": (SPACE, {}, {}),
        "partial": (SPACE, first, {"messages": [], "partial": True}),
        "off": ({**SPACE, "spaceHistoryState": "HISTORY_OFF"}, first, last),
    }
    root, reply = "google-chat:AAAA:abc", "google-chat:AAAA:BBB.CCC"
    # Independent version labels for the two messages in each account's view.
    visible = {
        "full": {root: 1, reply: 1},
        "edited": {root: 1, reply: 2},
        "private": {root: 1},
        "empty": {},
        "partial": {},
        "off": {},
    }
    published = {}
    for state in ("full", "edited", "private"):
        views["Bearer synthetic"] = pages[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        published[state] = {r["root_id"]: r["source_revision"] for r in rows}
        assert published[state].keys() == visible[state].keys()
    assert set(calls) == {"Bearer synthetic"}
    known = published["full"]
    assert known[reply] != published["edited"][reply]
    views["Bearer bob"] = full
    for primary, personal, indexed in product((*published, "empty"), pages, published):
        views["Bearer synthetic"], views["Bearer alice"] = pages[primary], pages[personal]
        revisions = published[indexed]
        grants = next(scan(revisions).permissions(None)).documents
        assert [grant.root_id for grant in grants] == sorted(revisions)
        for grant in grants:
            key = grant.root_id
            expected = tuple(
                f"usr:profile:team:{user}"
                for user, state in (("alice", personal), ("bob", "full"))
                if visible[state].get(key) == visible[primary].get(key) == visible[indexed][key]
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[key]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    views["Bearer synthetic"] = pages["partial"]
    with pytest.raises(ValueError, match="google_chat_page_invalid"):
        next(scan(known).content(None))
    views["Bearer synthetic"], views["Bearer alice"] = full, pages["partial"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:team:bob"]
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    views["Bearer synthetic"] = pages["private"]
    calls.clear()
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == reply
    assert calls == ["Bearer synthetic"] * 6


def test_profile_bindings(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    alice, bob = settings["profiles"]
    for field, value, error in (
        ("user_id", "bob", "duplicate user ID"),
        ("user_id", "alice\n", "whitespace"),
        ("access_token", settings["access_token"], "dedicated token"),
        ("access_token", bob["access_token"], "dedicated token"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(alice, field, value)
            with pytest.raises(ConfigError, match=error):
                scan({})
    env = alice["access_token"]["env"]
    for token in ("synthetic ", "bob\t"):
        monkeypatch.setenv(env, token)
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan({}).permissions(None))
    assert not calls
    views["Bearer bob"] = views["Bearer synthetic"]
    [row] = next(scan({}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    for token in (None, "alice\n"):
        if token is None:
            monkeypatch.delenv(env)
        else:
            monkeypatch.setenv(env, token)
        calls.clear()
        [grant] = next(scan(known).permissions(None)).documents
        assert grant.readers == ("usr:profile:team:bob",)
        assert calls == (["Bearer synthetic"] * 3 + ["Bearer bob"] * 3) * 2


if __name__ == "__main__":
    import json
    import sys

    server, _, _ = _space()
    with server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
