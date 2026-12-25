"""HubSpot CRM batch reads through HTTP, provider discovery and Arrow."""

import json
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.hubspot.config import Scope

SCOPE = {
    "object_type": "deals",
    "record_ids": ["12", "34"],
    "properties": ["dealname", "region", "amount"],
}
FIELDS = {"dealname": "Obnova 🦊", "amount": "0", "region": "東京"}
FIRST = {
    "id": "12",
    "archived": False,
    "url": "https://app-eu1.hubspot.com/contacts/789/record/0-3/12",
    "properties": {**FIELDS, "hs_object_id": "12", "private": "do not index"},
}
SECOND = {
    "id": "34",
    "archived": False,
    "url": "https://example.org/contacts/789/record/0-3/34",
    "properties": dict.fromkeys(SCOPE["properties"]),
}
BATCH = {"status": "COMPLETE", "results": [SECOND, FIRST]}


@pytest.fixture
def hubspot(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_HUBSPOT", "test-token")

    views = {"Bearer test-token": (200, BATCH)}
    scope = SCOPE.copy()

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/resource-permissions/2027-03-beta/permitted-users/search":
                params = json.loads(self.read_body())
                after = params.pop("after", "")
                if len(scope["record_ids"]) > 20:
                    ids = [row["id"] for row in params["inputs"]]
                    if len(ids) > 20:
                        return self.send_json(400, {})
                    return self.send_json(200, {"results": [{"userId": "101", "objectIds": ids}]})
                if self.headers.get("Authorization") != "Bearer test-token" or params != {
                    "inputs": [{"id": key} for key in scope["record_ids"]],
                    "action": "VIEW",
                    "objectTypeId": "0-3",
                    "limit": 1000,
                }:
                    return self.send_json(400, {})
                return self.send_json(*views.get(after, (400, {})))
            path = f"/crm/objects/2026-03/{scope['object_type']}/batch/read"
            if self.path != path or json.loads(self.read_body()) != {
                "inputs": [{"id": key} for key in scope["record_ids"]],
                "properties": scope["properties"],
                "propertiesWithHistory": [],
            }:
                return self.send_json(400, {})
            self.send_json(*views.get(self.headers.get("Authorization"), (403, {})))

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_HUBSPOT"},
        }
        yield settings, scope, views


def fixed(hubspot, kind, batch, status=200):
    settings, scope, views = hubspot
    views["Bearer test-token"] = (status, batch)
    return testkit.run_sync(
        "hubspot",
        kind,
        settings=settings,
        scope=scope,
        readers=["grp:sales"],
        limits=SMALL_GROUP,
    ).documents[0]["body"]


def test_selected_properties_and_ids(hubspot):
    row, empty = fixed(hubspot, "content", BATCH)["changes"]
    assert row["root_id"] == "hubspot:deals:12"
    assert row["readers"] == ["grp:sales"]
    assert row["metadata"] == {
        "source_uri": FIRST["url"],
        "source_type": "hubspot-record",
        "title": "dealname: Obnova 🦊",
        "project": "deals",
        "labels": [],
    }
    assert row["sections"][0]["text"] == "dealname: Obnova 🦊\n\nregion: 東京\namount: 0"
    assert empty["sections"][0]["text"] == "34"
    assert empty["metadata"]["source_uri"] == "https://api.hubapi.com/crm/objects/2026-03/deals/34"

    _, scope, _ = hubspot
    scope.update(object_type="companies", record_ids=["12"], properties=["name"])
    company = {"id": "12", "archived": False, "properties": {"name": "Acme"}}
    batch = {"status": "COMPLETE", "results": [company], "numErrors": 0, "errors": []}
    listing = fixed(hubspot, "reconcile", batch)
    assert listing["complete"] and listing["root_ids"] == ["hubspot:companies:12"]


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"status": "PENDING"}, "batch"),
        ({"partial": True}, "batch"),
        ({"error": {}}, "batch"),
        ({"errors": [{"category": "OBJECT_NOT_FOUND"}]}, "batch"),
        ({"numErrors": 1}, "batch"),
        ({"numErrors": False}, "batch"),
        ({"paging": {"next": {"link": "https://example.org"}}}, "batch"),
        ({"results": [FIRST]}, "batch"),
        ({"results": [FIRST, FIRST]}, "batch"),
        ({"results": [FIRST, {**SECOND, "id": "56"}]}, "record"),
        ({"results": [FIRST, {**SECOND, "warnings": [{}]}]}, "record"),
        (
            {"results": [FIRST, {**SECOND, "properties": {**FIELDS, "hs_object_id": "12"}}]},
            "record",
        ),
    ],
)
def test_incomplete_listing_fails(hubspot, changes, reason):
    with pytest.raises(ValueError, match=f"^hubspot_{reason}_invalid$"):
        fixed(hubspot, "reconcile", {**BATCH, **changes})


def test_unreadable_record(hubspot):
    _, scope, _ = hubspot
    for status in (401, 403, 429):
        with pytest.raises(ValueError, match=r"^(http_failure|rate_header_invalid)$"):
            fixed(hubspot, "content", {}, status)
    scope["record_ids"] = ["12", "34", "56"]
    last = dict(SECOND, id="56")
    for record in (
        dict(SECOND, archived=True),
        dict(SECOND, properties={}),
        dict(SECOND, properties={**FIELDS, "amount": {}}),
        dict(SECOND, status="error"),
    ):
        data = dict(BATCH, results=[FIRST, record, last])
        rows = fixed(hubspot, "content", data)["changes"]
        assert [r["sections"][0]["text"] == "\0" for r in rows] == [False, True, False]
        assert fixed(hubspot, "reconcile", data)["root_ids"] == [r["root_id"] for r in rows]
    error = {"category": "OBJECT_NOT_FOUND", "context": {"ids": ["34"]}}
    data = dict(BATCH, results=[FIRST, last], errors=[error], numErrors=1)
    assert fixed(hubspot, "content", data, status=207)["changes"] == rows
    with pytest.raises(ValueError, match=r"^hubspot_batch_invalid$"):
        fixed(hubspot, "content", dict(data, results=[FIRST, SECOND, last]))
    scope["record_ids"] = ["34"]
    with pytest.raises(ValueError, match=r"^hubspot_record_invalid$"):
        fixed(hubspot, "content", dict(data, results=[]))


def test_multi_status_requires_named_missing_ids(hubspot):
    for errors in (
        [],
        [{"category": "OBJECT_NOT_FOUND"}],
        [{"category": "RATE_LIMITS", "context": {"ids": ["34"]}}],
    ):
        with pytest.raises(ValueError, match=r"^hubspot_batch_invalid$"):
            fixed(hubspot, "content", dict(BATCH, results=[FIRST], errors=errors), status=207)


@oversized
def test_all_quarantined(hubspot, body):
    large = dict(FIRST, properties={**FIELDS, "region": body})
    with pytest.raises(ValueError, match="hubspot_record_invalid"):
        fixed(hubspot, "content", dict(BATCH, results=[large, dict(SECOND, archived=True)]))


def test_scope():
    cases: list[dict[str, object]] = [
        {"object_type": "contacts"},
        {"record_ids": []},
        {"record_ids": [str(i) for i in range(1, 102)]},
        {"record_ids": ["12", "12"]},
        {"record_ids": ["\uff11\uff12"]},
        {"properties": []},
        {"properties": ["dealname", "dealname"]},
        {"properties": ["dealname,private"]},
    ]
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})


def test_delegated_records(hubspot, monkeypatch):
    settings, scope, views = hubspot
    profiles = []
    for uid, user in (("101", "alice"), ("102", "bob")):
        env = "FYRR_TEST_HUBSPOT_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": uid, "access_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "sales",
        "provider": "hubspot",
        "permissions": "sync",
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    redacted = {**FIRST, "properties": {**FIELDS, "amount": None}}
    states = {
        "full": (200, BATCH),
        "redacted": (200, {**BATCH, "results": [redacted, SECOND]}),
        "partial": (200, {**BATCH, "results": [FIRST]}),
        "denied": (403, {}),
    }
    revisions = {}
    for state in ("full", "redacted"):
        views["Bearer test-token"] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
    first, second = "hubspot:deals:12", "hubspot:deals:34"
    assert revisions["full"][first] != revisions["redacted"][first]
    assert revisions["full"][second] == revisions["redacted"][second]
    views["Bearer bob"] = states["full"]
    assert not next(scan({}).permissions(None)).documents

    # Only the first record changes. An incomplete personal batch proves neither.
    published = {**revisions, "stale": {first: "stale", second: "stale"}}
    for primary, alice, indexed, permitted in product(revisions, states, published, [True, False]):
        views[""] = (
            200,
            {
                "results": [{"userId": "101", "objectIds": ["12", "34"] if permitted else ["34"]}],
                "paging": {"next": {"after": "next+1"}},
            },
        )
        views["next+1"] = (200, {"results": [{"userId": "102", "objectIds": ["12", "34"]}]})
        views["Bearer test-token"], views["Bearer alice"] = states[primary], states[alice]
        known = published[indexed]
        grants = next(scan(known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [first, second]
        for grant in grants:
            expected = tuple(
                f"usr:profile:sales:{user}"
                for user, personal in (("101", alice), ("102", "full"))
                if personal in revisions
                and (permitted or user == "102" or grant.root_id == second)
                and indexed != "stale"
                and (grant.root_id == second or personal == primary == indexed)
            )
            assert grant.readers == expected
            prefix = f"fyrr:proof:v1:{known[grant.root_id]}:"
            assert grant.permission_revision.startswith(prefix) == bool(expected)

    known = revisions["full"]
    views["Bearer test-token"] = views["Bearer alice"] = states["full"]
    missing = {"category": "OBJECT_NOT_FOUND", "context": {"ids": ["12"]}}
    views["Bearer alice"] = (207, dict(BATCH, results=[SECOND], errors=[missing]))
    grants = next(scan(known).permissions(None)).documents
    assert [g.readers for g in grants] == [
        ("usr:profile:sales:102",),
        ("usr:profile:sales:101", "usr:profile:sales:102"),
    ]
    views["Bearer alice"] = states["full"]
    for failure in (
        (403, {}),
        (200, {"results": [], "paging": {"next": {"after": "next+1"}}}),
        (200, {"results": [{"userId": "101", "objectIds": ["12"]}]}),
        (200, {"results": [{"userId": "102", "objectIds": ["56"]}]}),
        (200, {"results": [], "partial": True}),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(views, "next+1", failure)
            assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", "alice")
        with pytest.raises(ConfigError, match="numeric"):
            scan(known)
    views["Bearer test-token"] = states["partial"]
    with pytest.raises(ValueError, match="hubspot_batch_invalid"):
        next(scan(known).permissions(None))
    views["Bearer test-token"], views["Bearer alice"] = states["full"], states["partial"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:sales:102"]
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_HUBSPOT_ALICE", "test-token")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan(known).permissions(None))
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", "102")
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan(known)
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "access_token", settings["access_token"])
        with pytest.raises(ConfigError, match="dedicated token"):
            scan(known)
    # An ID removed from scope loses grants before the content delete.
    views[""] = (200, {"results": [{"userId": uid, "objectIds": ["12"]} for uid in ("101", "102")]})
    scope["record_ids"] = ["12"]
    views["Bearer test-token"] = views["Bearer bob"] = states["partial"]
    grants = next(scan(known).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        first: ("usr:profile:sales:101", "usr:profile:sales:102"),
        second: (),
    }
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == second
    ids = scope["record_ids"] = [str(i) for i in range(1, 22)]
    batch = (200, {"status": "COMPLETE", "results": [dict(SECOND, id=i) for i in ids]})
    views["Bearer test-token"] = views["Bearer alice"] = views["Bearer bob"] = batch
    rows = next(scan({}).content(None)).changes.to_pylist()
    many = {r["root_id"]: r["source_revision"] for r in rows}
    grants = next(scan(many).permissions(None)).documents
    assert len(grants) == 21 and all(g.readers == ("usr:profile:sales:101",) for g in grants)
    profiles.clear()
    revoked = next(scan(known).permissions(None)).documents
    assert {g.root_id: g.readers for g in revoked} == {first: (), second: ()}
