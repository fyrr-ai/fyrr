"""A read-only Snowflake projection through installed provider discovery, HTTP and Arrow."""

import gzip
import json
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.snowflake.config import Scope, Settings

SCOPE = {
    "database": "DOCS",
    "schema": "PUBLIC",
    "view": "GUIDES",
    "key": "ID",
    "columns": ["TITLE", "BODY"],
}
IDENTITY = ["TABLE_NAME", "ACCOUNT_USER", "ACTIVE_ROLE"]
NAMES = ["ID", "TITLE", "BODY"]
HANDLE = "536fad38-b564-4dc5-9892-a4543504df6c"
ROW = ["a/b", "Přehled", "Résumé 東京 🦊"]


def result(data, counts, names=NAMES):
    return {
        "sqlState": "00000",
        "code": "090001",
        "statementHandle": HANDLE,
        "resultSetMetaData": {
            "format": "jsonv2",
            "numRows": sum(counts),
            "rowType": [{"name": name} for name in names],
            "partitionInfo": [{"rowCount": n} for n in counts],
        },
        "data": data,
    }


@pytest.fixture
def sql_api(monkeypatch):
    monkeypatch.setenv("FYRR_SNOWFLAKE_TOKEN", "test-bearer")
    check = result([["GUIDES", "SYSTEM", "FYRR_READER"]], [1], IDENTITY)
    requests = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_POST(self):
            if (
                self.path != "/api/v2/statements"
                or not replies
                or self.headers.get("Authorization") != "Bearer test-bearer"
                or self.headers.get("X-Snowflake-Authorization-Token-Type") != "OAUTH"
            ):
                return self.send_json(400, {})
            requests.append(json.loads(self.read_body()))
            self.send_json(200, replies.pop(0))

        def do_GET(self):
            requests.append(self.path)
            if self.path != f"/api/v2/statements/{HANDLE}?partition=1" or not replies:
                return self.send_json(400, {})
            self.send_json(
                200,
                gzip.compress(json.dumps(replies.pop(0)).encode()),
                {"Content-Encoding": "gzip"},
            )

    with Serving(Handler) as server:

        def run(*pages, kind="content"):
            replies.extend([check, *pages] * (2 if kind == "reconcile" else 1))
            return testkit.run_sync(
                "snowflake",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_SNOWFLAKE_TOKEN"},
                    "warehouse": "FYRR_WH",
                    "role": "FYRR_READER",
                },
                scope=SCOPE,
                readers=["grp:ops"],
            ).documents[-1]["body"]

        yield run, requests, check


def test_view_rows(sql_api):
    run, requests, _ = sql_api
    first, second = run(result([ROW], [1, 1]), {"data": [["2", None, None]]})["changes"]
    common = {"warehouse": "FYRR_WH", "role": "FYRR_READER", "timeout": 25}
    assert requests == [
        common
        | {
            "statement": "SELECT TABLE_NAME, CURRENT_USER() AS ACCOUNT_USER, "
            "CURRENT_ROLE() AS ACTIVE_ROLE "
            'FROM "DOCS".INFORMATION_SCHEMA.VIEWS '
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            "bindings": {
                "1": {"type": "TEXT", "value": "PUBLIC"},
                "2": {"type": "TEXT", "value": "GUIDES"},
            },
        },
        common
        | {
            "statement": 'SELECT "ID", "TITLE", "BODY" FROM "DOCS"."PUBLIC"."GUIDES" '
            'ORDER BY "ID" LIMIT 100001'
        },
        f"/api/v2/statements/{HANDLE}?partition=1",
    ]
    assert first["root_id"] == "snowflake:DOCS.PUBLIC.GUIDES:a%2Fb"
    assert first["readers"] == ["grp:ops"]
    assert first["metadata"]["source_type"] == "snowflake-row"
    assert first["metadata"]["project"] == "DOCS.PUBLIC.GUIDES"
    assert first["sections"][0]["text"] == "Přehled\n\nBODY: Résumé 東京 🦊"
    assert second["sections"][0]["text"] == "2"
    listing = run(result([], [0]), kind="reconcile")
    assert listing["complete"] and listing["root_ids"] == []


def test_view_required(sql_api):
    run, requests, check = sql_api
    check["data"][0][0] = "OTHER"
    with pytest.raises(ValueError, match="snowflake_view_invalid"):
        run(result([], [0]))
    assert len(requests) == 1


@pytest.mark.parametrize(
    ("pages", "error"),
    [
        ([result([ROW], [1]) | {"code": "391908"}], "result"),
        ([result([ROW], [1]) | {"statementHandle": "../other"}], "result"),
        ([result([ROW], [1], ["ID", "BODY", "TITLE"])], "result"),
        ([result([ROW], [1, 1]), {"data": []}], "result"),
        ([result([ROW], [1, 1]), {"data": [["2", None, None]], "partial": True}], "result"),
        ([result([ROW], [1, 1]), {"data": [["2", None, None]], "code": "391908"}], "result"),
        ([result([ROW], [1, 1]), {"data": [["2", None, None]], "statementHandle": "x"}], "result"),
        ([result([ROW], [True])], "result"),
        ([result([ROW], [1, 100000])], "document_limit"),
        ([result([ROW[:-1]], [1])], "row"),
        ([result([ROW], [1, 1]), {"data": [ROW]}], "invalid_snapshot"),
        ([result([[None, "Title", "Text"]], [1])], "key"),
        ([result([["1", "Title", 10]], [1])], "row"),
    ],
)
def test_bad_partition(sql_api, pages, error):
    run, requests, _ = sql_api
    message = (
        error if error in ("document_limit", "invalid_snapshot") else f"snowflake_{error}_invalid"
    )
    with pytest.raises(ValueError, match=f"^{message}$"):
        run(*pages, kind="reconcile")
    # Reject invalid metadata before attempting any unprovided partition.
    assert len(requests) == 1 + len(pages)


def test_only_identifiers():
    for change in (
        {"view": 'A"; DROP TABLE B;--'},
        {"view": "GUIDES\n"},
        {"columns": ["A", "A"]},
        {"columns": ["ID"]},
        {"columns": ["COUNT(*)"]},
        {"query": "SELECT 1"},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(SCOPE | change)


def test_personal_rows(monkeypatch):
    users = ("SYSTEM", "ALICE", "BOB")
    for user in users:
        monkeypatch.setenv("TEST_" + user, user)
    profiles = [
        {"user_id": u, "role": u + "_ROLE", "access_token": {"env": "TEST_" + u}} for u in users[1:]
    ]
    second = ["b", "Other", "Private"]
    changed = [*ROW[:2], "Updated"]
    states = {
        "both": [ROW, second],
        "updated": [changed, second],
        "first": [ROW],
        "masked": [[*ROW[:2], None]],
        "second": [second],
        "short": [ROW, second],
        "wrong_user": [ROW],
        "wrong_role": [ROW],
        "empty": [],
    }
    views = {"SYSTEM": "both", "ALICE": "first", "BOB": "second"}
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            state = views[user]
            query = json.loads(self.read_body())
            role = user + "_ROLE"
            assert query["role"] == role and query["warehouse"] == "FYRR_WH"
            if "INFORMATION_SCHEMA" in query["statement"]:
                subject = "SYSTEM" if state == "wrong_user" else user
                active = "ADMIN" if state == "wrong_role" else role
                return self.send_json(200, result([["GUIDES", subject, active]], [1], IDENTITY))
            calls.append((user, state))
            rows = states[state]
            self.send_json(200, result(rows[:1], [1, 1] if len(rows) == 2 else [len(rows)]))

        def do_GET(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            assert self.path == f"/api/v2/statements/{HANDLE}?partition=1"
            state = views[user]
            self.send_json(200, {"data": [] if state == "short" else states[state][1:]})

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "TEST_SYSTEM"},
            "role": "SYSTEM_ROLE",
            "warehouse": "FYRR_WH",
            "profiles": profiles,
        }
        source = {
            "source_id": "docs",
            "provider": "snowflake",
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

        published = {}
        for state in ("both", "updated"):
            views["SYSTEM"] = state
            rows = next(scan({}).content(None)).changes.to_pylist()
            assert all(
                not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1"
                for r in rows
            )
            published[state] = {r["root_id"]: r["source_revision"] for r in rows}
        assert calls == [("SYSTEM", "both"), ("SYSTEM", "updated")]

        # Model raw values by key, independently of revision hashes and document rendering.
        def visible(state):
            if state in ("short", "wrong_role", "wrong_user"):
                return {}
            return {row[0]: row[1:] for row in states[state]}

        for current, personal, indexed in product((*published, "empty"), states, published):
            views.update(SYSTEM=current, ALICE=personal)
            known = published[indexed]
            grants = next(scan(known).permissions(None)).documents
            assert [g.root_id for g in grants] == list(known)
            for key, grant in zip(("a/b", "b"), grants, strict=True):
                expected = tuple(
                    f"usr:profile:docs:{u}"
                    for u in users[1:]
                    if visible(views[u]).get(key)
                    == visible(current).get(key)
                    == visible(indexed)[key]
                )
                assert grant.readers == expected
                proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
                assert grant.permission_revision.startswith(proof) == bool(expected)
        assert not any(state.startswith("wrong") for _, state in calls)
        known = published["both"]
        views.update(SYSTEM="short", ALICE="first")
        with pytest.raises(ValueError, match="snowflake_result_invalid"):
            next(scan(known).permissions(None))
        views["SYSTEM"] = "both"
        monkeypatch.delenv("TEST_ALICE")
        assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:BOB"]
        monkeypatch.setenv("TEST_ALICE", "BOB ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan(known).permissions(None))
        for duplicate in ({"user_id": "BOB"}, {"access_token": {"env": "TEST_SYSTEM"}}):
            with pytest.raises(ConfigError, match="profiles"):
                Settings.parse(settings | {"profiles": [profiles[0] | duplicate, profiles[1]]})
        views["SYSTEM"] = "second"
        [deleted] = next(scan(known).content(None)).changes.to_pylist()
        assert deleted["op"] == "delete" and deleted["root_id"] == next(iter(known))
