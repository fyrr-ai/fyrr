"""Authenticated visible card snapshots on a single Trello board."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.trello.config import Scope

BOARD = "a" * 24
SCOPE = {"board_id": BOARD}
CARD = {
    "id": "b" * 24,
    "idBoard": BOARD,
    "name": "Vývoj",
    "closed": False,
    "dateLastActivity": "2026-03-01T10:00:00Z",
    "desc": "Dořešit 🦊",
    "shortLink": "AbC12345",
}
OTHER = {**CARD, "id": "c" * 24, "shortLink": None, "name": "Další"}


@pytest.fixture
def trello(monkeypatch):
    board = {"id": BOARD, "closed": False}
    views = {"primary": [CARD]}
    headers = {}
    accounts = {}
    calls = []

    def credentials(user):
        key, token = f"{user}-key", f"{user}-token"
        accounts[f'OAuth oauth_consumer_key="{key}", oauth_token="{token}"'] = user
        env = "FYRR_TEST_TRELLO_" + user.upper()
        monkeypatch.setenv(env + "_KEY", key)
        monkeypatch.setenv(env + "_TOKEN", token)
        return {"api_key": {"env": env + "_KEY"}, "token": {"env": env + "_TOKEN"}}

    class Handler(JsonHandler):
        def do_GET(self):
            path = urlsplit(self.path)
            params = parse_qs(path.query, keep_blank_values=True)
            user = accounts.get(self.headers.get("Authorization"))
            calls.append(user)
            if user not in views:
                return self.send_json(401, {})
            if path.path == f"/1/boards/{BOARD}" and params == {"fields": ["closed"]}:
                return self.send_json(200, board)
            if path.path == f"/1/boards/{BOARD}/cards" and params == {
                "filter": ["visible"],
                "limit": ["1000"],
                "fields": ["idBoard,closed,name,desc,dateLastActivity,shortLink"],
            }:
                return self.send_json(200, views[user], headers)
            self.send_json(400, {})

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, **credentials("primary")}
        yield settings, board, views, headers, credentials, calls


def fixed(settings, kind="reconcile"):
    return testkit.run_sync("trello", kind, settings=settings, scope=SCOPE).documents[-1]["body"]


def test_visible_cards(trello):
    settings, board, views, *_ = trello
    views["primary"] += [
        {**OTHER, "closed": True},
        {**CARD, "id": "d" * 24, "name": ""},
        {**OTHER, "id": "e" * 24, "name": " "},
    ]
    [card, *unnamed] = fixed(settings, "content")["changes"]
    titles = [other["metadata"]["title"] for other in unnamed]
    assert titles == ["Card AbC12345", "Card " + "e" * 24]
    assert card["root_id"] == f"trello:card:{CARD['id']}"
    assert card["readers"] == ["grp:testkit"]
    assert card["sections"] == [{"text": "Vývoj\n\nDořešit 🦊"}]
    assert card["metadata"] == {
        "source_type": "trello-card",
        "source_uri": "https://trello.com/c/AbC12345",
        "project": BOARD,
        "title": "Vývoj",
        "updated_at": CARD["dateLastActivity"],
        "labels": [],
    }
    result = fixed(settings)
    assert result["complete"]
    assert result["root_ids"] == [other["root_id"] for other in (card, *unnamed)]
    board["closed"] = True
    assert fixed(settings)["root_ids"] == []


def test_card_integrity(trello):
    settings, board, views, *_ = trello
    for change in (
        {"closed": 0},
        {"id": "bad"},
        {"dateLastActivity": "2026-01-02"},
        {"shortLink": "invalid?x"},
        {"desc": None},
        {"partial": True},
    ):
        views["primary"] = [CARD | change]
        with pytest.raises(ValueError, match="trello_card_invalid"):
            fixed(settings)
    views["primary"] = [CARD, {**CARD, "closed": True}]
    with pytest.raises(ValueError, match="trello_card_invalid"):
        fixed(settings)
    views["primary"] = [{**CARD, "idBoard": "other"}]
    with pytest.raises(ValueError, match="trello_board_mismatch"):
        fixed(settings)
    views["primary"] = []
    board["id"] = "other"
    with pytest.raises(ValueError, match="trello_board_mismatch"):
        fixed(settings)
    board.update(id=BOARD, closed=True, errors=["partial"])
    with pytest.raises(ValueError, match="trello_board_invalid"):
        fixed(settings)
    with pytest.raises(ConfigError, match="board_id"):
        Scope.parse({"board_id": BOARD + "\n"})


def test_refuse_possible_truncation(trello):
    settings, _, views, headers, *_ = trello
    for name in ("Link", "Content-Range"):
        headers[name] = "partial"
        with pytest.raises(ValueError, match="trello_response_incomplete"):
            fixed(settings)
        headers.clear()
    views["primary"] = [{**CARD, "id": f"{i:024x}"} for i in range(1000)]
    with pytest.raises(ValueError, match="trello_board_too_large"):
        fixed(settings)


@pytest.fixture
def delegated(trello):
    settings, _, views, _, credentials, calls = trello
    settings["profiles"] = [{"user_id": user, **credentials(user)} for user in ("alice", "bob")]
    source = {
        "source_id": "delivery",
        "provider": "trello",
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


def test_delegated_cards(delegated):
    scan, settings, views, calls = delegated
    states = {
        "full": [CARD, OTHER],
        "edited": [{**CARD, "desc": "edited"}, OTHER],
        "subset": [OTHER],
        "quarantined": [{**CARD, "desc": "\0"}, OTHER],
        "partial": [OTHER, {**CARD, "desc": None}],
    }
    root, other = (f"trello:card:{item['id']}" for item in (CARD, OTHER))
    revisions = {}
    for state in ("full", "edited"):
        views["primary"] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
    assert revisions["full"][root] != revisions["edited"][root]
    assert set(calls) == {"primary"}
    views["primary"] = views["alice"] = states["full"]
    views["bob"] = states["subset"]
    assert not next(scan({}).permissions(None)).documents

    # Only a complete personal read can prove a match against both other views.
    alice, bob = "usr:profile:delivery:alice", "usr:profile:delivery:bob"
    for primary, personal, published in product(
        ("full", "edited", "subset", "quarantined"), states, ("full", "edited", "stale")
    ):
        views["primary"], views["alice"] = states[primary], states[personal]
        known = revisions.get(published, {root: "stale", other: revisions["full"][other]})
        expected = {
            root: (alice,) if primary == personal == published else (),
            other: (bob,) if personal == "partial" else (alice, bob),
        }
        grants = next(scan(known).permissions(None)).documents
        assert {g.root_id: g.readers for g in grants} == expected
        for g in grants:
            proof = f"fyrr:proof:v1:{known[g.root_id]}:"
            assert g.permission_revision.startswith(proof) == bool(g.readers)

    known = revisions["full"]
    views["primary"] = states["partial"]
    with pytest.raises(ValueError, match="trello_card_invalid"):
        next(scan(known).permissions(None))
    views["primary"] = states["full"]
    del views["alice"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:delivery:bob"]
    views["primary"] = states["subset"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == root
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)


def test_profile_credentials(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    alice, bob = settings["profiles"]
    views["alice"] = views["bob"] = views["primary"]
    [row] = next(scan({}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    calls.clear()
    for field in ("api_key", "token"):
        env = alice[field]["env"]
        with monkeypatch.context() as patch:
            patch.setitem(alice, field, settings[field])
            with pytest.raises(ConfigError, match="separate keys"):
                scan(known)
        with monkeypatch.context() as patch:
            patch.setenv(env, "bob-token")
            with pytest.raises(ConfigError, match="dedicated token"):
                next(scan(known).permissions(None))
        assert not calls
        for value in (None, 'bad"header', "x\n", "ř"):
            with monkeypatch.context() as patch:
                if value is None:
                    patch.delenv(env)
                else:
                    patch.setenv(env, value)
                [grant] = next(scan(known).permissions(None)).documents
                assert grant.readers == ("usr:profile:delivery:bob",)
                assert calls == (["primary"] * 2 + ["bob"] * 2) * 2
                calls.clear()
    bob["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan(known)
