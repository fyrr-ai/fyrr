"""Miro board items through the installed provider, HTTP and Arrow."""

import json
import sys
from dataclasses import asdict
from datetime import datetime
from itertools import product
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from fake_http import JsonHandler, Serving
from jsonschema import Draft7Validator, FormatChecker

from fyrr_connectors import host, runtime, testkit
from fyrr_connectors.config import ConfigError

ITEM = {
    "id": "123",
    "type": "sticky_note",
    "modifiedAt": "2026-03-01T10:00:00Z",
    "data": {"content": "<p>T<b>ý</b>m &amp; 東京 🦊</p><script>hidden</script>"},
}


def _board():
    first = {"data": [ITEM], "size": 1, "limit": 50, "cursor": "a+b"}
    last = {"data": [], "size": 0, "limit": 50}

    views = {"Bearer synthetic": (first, last)}
    calls = []
    paths = []

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": paths})

        def do_GET(self):
            paths.append(self.path)
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            cursor = query.pop("cursor", [])
            auth = self.headers.get("Authorization")
            calls.append(auth)
            if auth not in views:
                return self.send_json(
                    403 if auth == "Bearer denied-marker" else 401, {"error": "response-marker"}
                )
            if (
                url.path != "/v2/boards/abc=/items"
                or query != {"limit": ["50"]}
                or cursor not in ([], ["a+b"])
            ):
                return self.send_json(400, {})
            page = views[auth][int(bool(cursor))]
            if error := page.get("error") or page.pop("error_once", None):
                return self.send_json(*error)
            self.send_json(200, page)

    return Serving(Handler), views, calls


@pytest.fixture
def miro(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_MIRO", "synthetic")
    server, views, calls = _board()
    with server:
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


SPEC = json.loads((Path(__file__).parent / "specs/miro/items.json").read_text())
SCHEMAS = SPEC["components"]["schemas"]
# Miro's oneOf branches overlap (even {} matches several). Select by item type,
# then check the corresponding data schema as well as the entire page.
VARIANTS = SCHEMAS["WidgetDataOutput"].pop("oneOf")
PAGE = "GenericItemCursorPaged"
FORMATS = FormatChecker()


@FORMATS.checks("date-time", raises=ValueError)
def timestamp(value):
    return not isinstance(value, str) or datetime.fromisoformat(value).tzinfo is not None


VALIDATOR = Draft7Validator(SPEC, format_checker=FORMATS)


def validate(page, status=200):
    name = PAGE if status == 200 else f"Error{status}"
    VALIDATOR.evolve(schema=SCHEMAS[name]).validate(page)
    if status == 200:
        for item in page.get("data", []):
            if "data" in item:
                variant = item["type"].title().replace("_", "") + "Data"
                assert {"$ref": f"#/components/schemas/{variant}"} in VARIANTS
                VALIDATOR.evolve(schema=SCHEMAS[variant]).validate(item["data"])


def omissions(name, obj):
    schema = SCHEMAS[name]
    assert obj.keys() == schema["properties"].keys()
    for key, field in schema["properties"].items():
        # No field in this slice allows null. Flag a schema update that changes this.
        assert not field.get("nullable")
        if key not in schema.get("required", []):
            yield key, {k: v for k, v in obj.items() if k != key}
        if "$ref" in field and key != "data":
            for child, value in omissions(field["$ref"].split("/")[-1], obj[key]):
                yield f"{key}.{child}", obj | {key: value}


def test_optional_fields(miro, subtests, monkeypatch):
    settings, views, _ = miro
    first, last = views["Bearer synthetic"]
    user = {"type": "user", "id": "42"}
    item = dict(
        ITEM,
        createdAt=ITEM["modifiedAt"],
        createdBy=user,
        modifiedBy=user,
        parent={"id": "42"},
        geometry={"width": 10, "height": 20, "rotation": 0},
        position={"x": 1, "y": 2, "origin": "center", "relativeTo": "canvas_center"},
        data={"content": "東京", "shape": "square"},
    )
    links = {
        key: f"https://api.miro.com/{key}" for key in ("first", "last", "next", "prev", "self")
    }
    page = dict(first, data=[item], links=links, total=2)
    last.update(data=[{**ITEM, "id": "456"}], size=1, total=2)
    validate(last)

    def check(answer, expected, updated=ITEM["modifiedAt"]):
        validate(answer)
        views["Bearer synthetic"] = answer, last
        changes = fixed(settings, "content")["changes"]
        assert changes.pop()["root_id"] == "miro:abc=:456"
        if expected is None:
            assert not changes
        else:
            [row] = changes
            assert row["sections"] == [{"text": expected}]
            assert row["metadata"].get("updated_at") == updated

    validate(page)
    for key, answer in omissions(PAGE, page):
        with subtests.test(page=key):
            if key in ("data", "cursor"):
                # Missing results or a promised second page without a cursor cannot prove deletion.
                validate(answer)
                views["Bearer synthetic"] = answer, last
                with pytest.raises(ValueError, match="miro_page_invalid"):
                    fixed(settings)
            else:
                check(answer, "Sticky note\n\n東京")
    for key, changed in omissions("GenericItem", item):
        with subtests.test(item=key):
            check(
                dict(page, data=[changed]),
                "\0" if key == "data" else "Sticky note\n\n東京",
                None if key == "modifiedAt" else ITEM["modifiedAt"],
            )
    for kind, data, expected, exceptions in (
        ("sticky_note", item["data"], "Sticky note\n\n東京", {"content": "\0"}),
        ("text", {"content": "東京"}, "Text\n\n東京", {}),
        ("shape", {"content": "東京", "shape": "circle"}, "Shape\n\n東京", {"content": None}),
        ("frame", {"title": "Plan", "format": "custom", "type": "grid"}, "Plan", {"title": None}),
        ("image", {"title": "Plan", "imageUrl": "https://example.org/i"}, None, {}),
        (
            "card",
            {
                "title": "Plan",
                "description": "Úkol",
                "assigneeId": "7",
                "dueDate": ITEM["modifiedAt"],
            },
            "Plan\n\nÚkol",
            {"title": "Card\n\nÚkol", "description": "Plan"},
        ),
    ):
        validate(dict(page, data=[dict(item, type=kind, data=data)]))
        for key, changed in omissions(kind.title().replace("_", "") + "Data", data):
            with subtests.test(kind=kind, field=key):
                check(
                    dict(page, data=[dict(item, type=kind, data=changed)]),
                    exceptions.get(key, expected),
                )

    # Error bodies are optional. Only the HTTP status decides whether to retry or stop.
    monkeypatch.setattr("time.sleep", lambda _: None)
    views["Bearer synthetic"] = page, last
    for status in (400, 401, 404, 429):
        error = {"status": status, "type": "error", "message": "", "code": "error"}
        for key, body in omissions(f"Error{status}", error):
            with subtests.test(status=status, field=key):
                validate(body, status)
                page["error_once"] = status, body
                if status == 429:
                    assert len(fixed(settings, "content")["changes"]) == 2
                else:
                    # An HTTP failure cannot establish a complete listing.
                    code = "miro_token_refused" if status == 401 else "http_failure"
                    with pytest.raises(ValueError, match=code):
                        fixed(settings)


def test_failed_second_page(miro, monkeypatch, subtests):
    settings, views, calls = miro
    _, last = views["Bearer synthetic"]
    monkeypatch.setattr("time.sleep", lambda _: None)
    for status, reason in (
        (401, "credential_refused"),
        (403, "permission_missing"),
        (404, "not_found"),
        (429, "rate_limited"),
        (500, "other"),
        (503, "other"),
    ):
        with subtests.test(status=status):
            calls.clear()
            last["error"] = status, {"error": "response-marker"}
            code = "miro_token_refused" if status == 401 else "http_failure"
            with pytest.raises(ValueError, match=f"^{code}$") as failure:
                fixed(settings, "content")
            assert host._failure(failure.value) == {"t": "failed", "code": code, "cause": reason}
            assert len(calls) == (7 if status in (429, 500, 503) else 2)


def test_simulated_answers(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "scripts"))
    from live_simulated import miro

    with miro.fixture(tmp_path, "東京") as (settings, _, env, _, revoke, _):
        url = settings["api_endpoint"] + miro.PATH
        headers = {"Authorization": f"Bearer {env[miro.ALICE]}"}
        for status in (401, 400, 200, 404):
            if status == 404:
                revoke()
            response = requests.get(
                url,
                params={} if status == 400 else {"limit": 50},
                headers={} if status == 401 else headers,
                timeout=5,
            )
            assert response.status_code == status
            validate(response.json(), status)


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
        {**ITEM, "type": "image", "id": "6", "data": {"title": "Map"}},
        {**ITEM, "type": "shape", "id": "7", "data": {}},
    ]
    first["total"] = len(items) + 1
    last.update(data=items, size=len(items), total=len(items) + 1)
    validate(first)
    validate(last)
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
    last["error_once"] = 429, {}
    result = fixed(settings)
    assert result["complete"] and len(result["root_ids"]) == 5 and waits == [4]


def test_invalid_item(miro):
    settings, views, _ = miro
    first, _ = views["Bearer synthetic"]
    change: dict
    for change in (
        {"id": "other"},
        {"type": "text", "data": {}},
        {"data": None},
        {"modifiedAt": None},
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
        {"total": 1},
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
    assert len(fixed(settings)["root_ids"]) == 2
    first["total"] = 3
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
        "unreadable": ({**first, "data": [{**ITEM, "data": {}}]}, second),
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
        "unreadable": {other: "same"},
        "subset": {other: "same"},
        "absent": {},
        "partial": {},
        "truncated": {},
        "stale": {root: "old", other: "same"},
    }
    views["Bearer bob"] = pages["full"]
    for primary, personal, indexed in product(
        ("full", "redacted", "unreadable", "subset", "absent"), pages, published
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


if __name__ == "__main__":
    # Serve the same board to scripts/diff-vs-main.
    server, views, _ = _board()
    first, last = views["Bearer synthetic"]
    views["Bearer alice"] = views["Bearer bob"] = first, last
    refused = {"error": (401, {"error": "response-marker"})}
    views["Bearer expires"] = first, refused
    views["Bearer expires-primary"] = dict(first, data=[dict(ITEM, id="456")]), refused
    with server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
