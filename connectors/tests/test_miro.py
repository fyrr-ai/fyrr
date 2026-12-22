"""Miro board items through the installed provider, HTTP and Arrow."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError

ITEM = {
    "id": "123",
    "type": "sticky_note",
    "modifiedAt": "2026-03-01T10:00:00Z",
    "data": {"content": "<p>T<b>ý</b>m &amp; 東京 🦊</p><script>hidden</script>"},
}


@pytest.fixture
def miro(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_MIRO", "synthetic")
    first = {"data": [ITEM], "size": 1, "limit": 50, "cursor": "a+b"}
    last = {"data": [], "size": 0, "limit": 50}

    views = {"Bearer synthetic": (first, last)}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            cursor = query.pop("cursor", [])
            auth = self.headers.get("Authorization")
            calls.append(auth)
            if auth not in views:
                return self.send_json(401, {})
            if (
                url.path != "/v2/boards/abc=/items"
                or query != {"limit": ["50"]}
                or cursor not in ([], ["a+b"])
            ):
                return self.send_json(400, {})
            page = views[auth][int(bool(cursor))]
            self.send_json(429 if page.pop("limited", False) else 200, page)

    with Serving(Handler) as server:
        yield (
            {
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_TEST_MIRO"},
            },
            views,
            calls,
        )


def fixed(settings, kind="reconcile"):
    result = testkit.run_sync("miro", kind, settings=settings, scope={"board_id": "abc="})
    return result.documents[-1]["body"]


def test_board_items(miro, monkeypatch):
    settings, views, _ = miro
    first, last = views["Bearer synthetic"]
    items = [
        {
            **ITEM,
            "id": "2",
            "type": "card",
            "data": {"title": "<b>Úkol</b>", "description": "Plán"},
        },
        {**ITEM, "id": "3", "type": "frame", "data": {"title": "Návrh"}},
        {**ITEM, "id": "4", "type": "shape"},
        {**ITEM, "id": "5", "type": "text"},
        {**ITEM, "type": "image"},
        {**ITEM, "type": "shape", "data": {}},
    ]
    first["total"] = len(items) + 1
    last.update(data=items, size=len(items), total=len(items) + 1)
    [note, card, frame, shape, label] = fixed(settings, "content")["changes"]
    assert note["root_id"] == "miro:abc=:123"
    assert note["readers"] == ["grp:testkit"]
    assert note["metadata"] == {
        "source_type": "miro-sticky-note",
        "source_uri": "https://miro.com/app/board/abc=/?moveToWidget=123",
        "title": "Sticky note",
        "project": "abc=",
        "updated_at": ITEM["modifiedAt"],
        "labels": [],
    }
    assert note["sections"] == [{"text": "Sticky note\n\nTým & 東京 🦊"}]
    assert card["sections"] == [{"text": "Úkol\n\nPlán"}]
    assert frame["sections"] == [{"text": "Návrh"}]
    assert shape["sections"] == [{"text": "Shape\n\nTým & 東京 🦊"}]
    assert label["sections"] == [{"text": "Text\n\nTým & 東京 🦊"}]
    waits: list[float] = []
    monkeypatch.setattr("time.sleep", waits.append)
    last["limited"] = True
    result = fixed(settings)
    assert result["complete"] and len(result["root_ids"]) == 5 and waits == [4]


def test_invalid_item(miro):
    settings, views, _ = miro
    first, _ = views["Bearer synthetic"]
    change: dict
    for change in (
        {"id": "other"},
        {"data": {}},
        {"data": {"content": None}},
        {"partial": True},
        {"modifiedAt": "2026-01-01"},
        {"boardId": "other"},
    ):
        first["data"] = [ITEM | change]
        with pytest.raises(ValueError, match="miro_item_invalid"):
            fixed(settings)


def test_invalid_page(miro):
    settings, views, calls = miro
    first, last = views["Bearer synthetic"]
    change: dict
    for change in (
        {"total": 2},
        {"size": 0},
        {"size": True},
        {"errors": ["partial"]},
        {"partial": True},
        {"limit": 1},
        {"cursor": ""},
        {"cursor": "a+b"},
        {"links": {"next": "url"}},
    ):
        last.clear()
        last.update({"data": [{**ITEM, "id": "2"}], "size": 1, "limit": 50} | change)
        with pytest.raises(ValueError, match="miro_page_invalid"):
            fixed(settings)

    calls.clear()
    first["total"] = 0
    with pytest.raises(ValueError, match="miro_page_invalid"):
        fixed(settings)
    assert len(calls) == 1

    first["total"] = 2
    last.clear()
    last.update(data=[{**ITEM, "id": "2"}], size=1, limit=50)
    for total in (None, True, 2.0, 3):
        last["total"] = total
        with pytest.raises(ValueError, match="miro_page_invalid"):
            fixed(settings)
    last.pop("total")
    with pytest.raises(ValueError, match="miro_page_invalid"):
        fixed(settings)
    for count in (1, 3):
        first["total"] = last["total"] = count
        with pytest.raises(ValueError, match="miro_page_invalid"):
            fixed(settings)


@pytest.fixture
def delegated(miro, monkeypatch):
    settings, views, calls = miro
    settings["profiles"] = []
    for user in ("alice", "bob"):
        env = f"FYRR_TEST_MIRO_{user.upper()}"
        monkeypatch.setenv(env, user)
        settings["profiles"].append({"user_id": user, "access_token": {"env": env}})
    source = {
        "source_id": "board",
        "provider": "miro",
        "permissions": "sync",
        "settings": settings,
        "scope": {"board_id": "abc="},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    return scan, settings, views, calls


def test_delegated_items(delegated):
    scan, settings, views, calls = delegated
    first, empty = views["Bearer synthetic"]
    second = {**empty, "size": 1, "data": [{**ITEM, "id": "456"}]}
    pages = {
        "full": (first, second),
        "redacted": ({**first, "data": [{**ITEM, "data": {"content": "short"}}]}, second),
        "subset": (second, empty),
        "absent": (empty, empty),
        "partial": (first, {**second, "errors": ["incomplete"]}),
        "truncated": ({**first, "total": 3}, {**second, "total": 3}),
    }
    root, other = "miro:abc=:123", "miro:abc=:456"
    published = {}
    for state in ("full", "redacted"):
        views["Bearer synthetic"] = pages[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        published[state] = {r["root_id"]: r["source_revision"] for r in rows}
    assert set(calls) == {"Bearer synthetic"}
    known = published["full"]
    assert known[root] != published["redacted"][root]
    published["stale"] = {root: "old", other: known[other]}

    # Model the rendered items independently of the connector and its revision hashes.
    visible = {
        "full": {root: "full", other: "same"},
        "redacted": {root: "redacted", other: "same"},
        "subset": {other: "same"},
        "absent": {},
        "partial": {},
        "truncated": {},
        "stale": {root: "old", other: "same"},
    }
    views["Bearer bob"] = pages["full"]
    for primary, personal, indexed in product(
        ("full", "redacted", "subset", "absent"), pages, published
    ):
        views["Bearer synthetic"], views["Bearer alice"] = pages[primary], pages[personal]
        revisions = published[indexed]
        grants = next(scan(revisions).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [root, other]
        for grant in grants:
            key = grant.root_id
            expected = tuple(
                f"usr:profile:board:{user}"
                for user, state in (("alice", personal), ("bob", "full"))
                if visible[state].get(key) == visible[primary].get(key) == visible[indexed][key]
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[key]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    views["Bearer synthetic"] = pages["partial"]
    with pytest.raises(ValueError, match="miro_page_invalid"):
        next(scan(known).permissions(None))
    views["Bearer synthetic"], views["Bearer alice"] = pages["full"], pages["partial"]
    assert not next(scan({}).permissions(None)).documents
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:board:bob"]
    settings["profiles"].clear()
    assert all(not grant.readers for grant in next(scan(known).permissions(None)).documents)
    views["Bearer synthetic"] = pages["subset"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == root


def test_profile_bindings(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    alice, bob = settings["profiles"]
    for account in (settings, bob):
        with monkeypatch.context() as patch:
            patch.setitem(alice, "access_token", account["access_token"])
            with pytest.raises(ConfigError, match="dedicated token"):
                scan({})
    with monkeypatch.context() as patch:
        patch.setitem(alice, "user_id", "bob")
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan({})
    env = alice["access_token"]["env"]
    for token in ("synthetic ", "bob\t"):
        monkeypatch.setenv(env, token)
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan({}).permissions(None))
    assert not calls
    monkeypatch.delenv(env)
    views["Bearer bob"] = views["Bearer synthetic"]
    [row] = next(scan({}).content(None)).changes.to_pylist()
    [grant] = next(scan({row["root_id"]: row["source_revision"]}).permissions(None)).documents
    assert grant.readers == ("usr:profile:board:bob",)
