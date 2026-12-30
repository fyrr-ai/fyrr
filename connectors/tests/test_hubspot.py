"""HubSpot CRM reads through HTTP, provider discovery and Arrow."""

import json
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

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


DEALS = {"object_type": "deals", "properties": SCOPE["properties"]}
TICKETS = {"object_type": "tickets", "properties": ["subject"]}
TICKET = {"id": "12", "archived": False, "properties": {"subject": "Refund"}}
NEXT = {"next": {"after": "next+1"}}


@pytest.fixture
def hubspot(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_HUBSPOT", "test-token")

    views = {"Bearer test-token": (200, BATCH)}
    scope = SCOPE.copy()

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            kind = url.path.removeprefix("/crm/v3/objects/")
            query = parse_qs(url.query, keep_blank_values=True)
            after = query.pop("after", [])
            token = self.headers.get("Authorization")
            views.setdefault("calls", []).append((token, kind, after))
            names = {obj["object_type"]: obj["properties"] for obj in scope["objects"]}
            if kind not in names or query != {
                "limit": ["100"],
                "properties": [",".join(names[kind])],
            }:
                return self.send_json(400, {})
            self.send_json(*views.get((token, kind, *after), (400, {})))

        def do_POST(self):
            if self.path == "/resource-permissions/2027-03-beta/permitted-users/search":
                params = json.loads(self.read_body())
                after = params.pop("after", "")
                if "objects" in scope:
                    if self.headers.get("Authorization") != "Bearer test-token":
                        return self.send_json(403, {})
                    ids = tuple(row["id"] for row in params["inputs"])
                    return self.send_json(*views.get((params["objectTypeId"], ids), (400, {})))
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
    assert Scope.parse({"objects": [DEALS]}).objects
    for objects in (
        [],
        [DEALS, DEALS],
        [dict(DEALS, properties=["bad,name"])],
        [dict(DEALS, object_type="*")],
        [dict(DEALS, object_type="notes")],
    ):
        with pytest.raises(ConfigError):
            Scope.parse({"objects": objects})
    for key in SCOPE:
        with pytest.raises(ConfigError):
            Scope.parse({"objects": [DEALS], key: SCOPE[key]})
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})


@pytest.fixture
def delegated(hubspot, monkeypatch):
    settings, scope, _ = hubspot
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

    return scan


def test_delegated_records(hubspot, monkeypatch, delegated):
    settings, scope, views = hubspot
    profiles = settings["profiles"]
    scan = delegated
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


def test_object_walks(hubspot, delegated):
    _, scope, views = hubspot
    legacy = fixed(hubspot, "content", BATCH)["changes"]
    assert (
        legacy[0]["source_revision"]
        == "ad4e8000d8f2b93e8acb6c968d7f29d1d5798dfde80697890ac281293d4a86e7"
    )
    scope.clear()
    scope["objects"] = [DEALS, TICKETS]
    token = "Bearer test-token"
    views[token, "deals"] = (200, {"results": [FIRST], "paging": NEXT})
    views[token, "deals", "next+1"] = (200, {"results": [SECOND]})
    views[token, "tickets"] = (200, {"results": [TICKET]})
    rows = fixed(hubspot, "content", BATCH)["changes"]
    assert rows[:2] == legacy
    assert views["calls"] == [
        (token, "deals", []),
        (token, "deals", ["next+1"]),
        (token, "tickets", []),
    ]
    assert rows[2]["root_id"] == "hubspot:tickets:12"

    known = {
        row["root_id"]: row["source_revision"]
        for row in next(delegated({}).content(None)).changes.to_pylist()
    }
    views[token, "deals"] = (403, {})
    views[token, "tickets"] = (200, {"results": [dict(TICKET, id="56")]})
    scope["objects"].append({"object_type": "contacts", "properties": ["email"]})
    views[token, "contacts"] = (
        200,
        {"results": [dict(TICKET, properties={"email": "a@example.org"})]},
    )
    views["calls"].clear()
    scan = delegated(known)
    changes = [row for batch in scan.content("previous") for row in batch.changes.to_pylist()]
    assert [(row["op"], row["root_id"]) for row in changes] == [
        ("upsert", "hubspot:tickets:56"),
        ("upsert", "hubspot:contacts:12"),
        ("delete", "hubspot:tickets:12"),
    ]
    assert [kind for _, kind, _ in views["calls"]] == ["deals", "tickets", "contacts"] * 2
    assert scan._unread_counts() == {"forbidden": 1}
    assert set(next(delegated(known).listing(None)).root_ids) == {
        "hubspot:deals:12",
        "hubspot:deals:34",
        "hubspot:tickets:56",
        "hubspot:contacts:12",
    }


def test_incomplete_object_walk(hubspot, delegated, monkeypatch):
    from fyrr_connectors import _http, _snapshot

    _, scope, views = hubspot
    scope.clear()
    scope["objects"] = [TICKETS, DEALS]
    token = "Bearer test-token"
    views[token, "tickets"] = (200, {"results": []})
    views[token, "deals"] = (200, {"results": [FIRST], "paging": NEXT})
    known = {"hubspot:tickets:12": "old", "hubspot:deals:34": "old"}

    def fails(reason):
        with pytest.raises(ValueError, match=f"^{reason}$"):
            for batch in delegated(known).content(None):
                assert set(batch.changes["op"].to_pylist()) == {"upsert"}

    for status in (403, 400):
        views[token, "deals", "next+1"] = (status, {})
        fails("http_failure")
    for page, reason in [
        ({"results": [SECOND], "paging": NEXT}, "invalid_page"),
        ({"results": [SECOND], "paging": {"next": {"after": 3}}}, "invalid_page"),
        ({"results": [SECOND], "partial": True}, "invalid_page"),
        ({"results": [{}]}, "hubspot_record_invalid"),
        ({"results": [FIRST]}, "invalid_snapshot"),
    ]:
        views[token, "deals", "next+1"] = (200, page)
        fails(reason)
    views[token, "deals", "next+1"] = (200, {"results": [SECOND]})
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "MAX_ENTRIES", 1)
        fails("document_limit")
    monkeypatch.setattr(_http, "MAX_PAGES", 2)
    fails("request_limit")


def test_object_permissions(hubspot, delegated):
    _, scope, views = hubspot
    scope.clear()
    scope["objects"] = [DEALS, TICKETS]
    for token in ("Bearer test-token", "Bearer alice", "Bearer bob"):
        views[token, "deals"] = (200, {"results": [FIRST, SECOND]})
        views[token, "tickets"] = (200, {"results": [TICKET]})
    known = {
        r["root_id"]: r["source_revision"]
        for r in next(delegated({}).content(None)).changes.to_pylist()
    }
    views["Bearer alice", "deals"] = (
        200,
        {"results": [dict(FIRST, properties={"dealname": "Obnova 🦊"}), SECOND]},
    )
    views["Bearer bob", "deals"] = (200, {"results": [FIRST]})
    views["Bearer bob", "tickets"] = (403, {})
    views["0-3", ("12", "34")] = (
        200,
        {"results": [{"userId": uid, "objectIds": ["12", "34"]} for uid in ("101", "102")]},
    )
    views["0-5", ("12",)] = (200, {"results": [{"userId": "101", "objectIds": ["12"]}]})

    def grants():
        return {g.root_id: g.readers for g in next(delegated(known).permissions(None)).documents}

    alice, bob = ("usr:profile:sales:101",), ("usr:profile:sales:102",)
    assert grants() == {
        "hubspot:deals:12": bob,
        "hubspot:deals:34": alice,
        "hubspot:tickets:12": alice,
    }
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(views, ("0-3", ("12", "34")), (403, {}))
        assert grants() == {
            "hubspot:deals:12": (),
            "hubspot:deals:34": (),
            "hubspot:tickets:12": alice,
        }
    views["Bearer test-token", "deals"] = (403, {})
    assert grants() == {"hubspot:deals:12": (), "hubspot:deals:34": (), "hubspot:tickets:12": alice}


@pytest.mark.parametrize("kind", ["permissions", "members"])
@pytest.mark.parametrize("failure", ["http_failure", "request_limit", "forbidden"])
def test_object_view_failure(hubspot, delegated, monkeypatch, kind, failure):
    from fyrr_connectors import _http

    _, scope, views = hubspot
    scope.clear()
    scope["objects"] = [TICKETS]
    ids = tuple(sorted(str(i) for i in range(1, 22)))
    page = (200, {"results": [dict(TICKET, id=key) for key in ids]})
    for token in ("Bearer test-token", "Bearer alice", "Bearer bob"):
        views[token, "tickets"] = page
    known = {
        row["root_id"]: row["source_revision"]
        for row in next(delegated({}).content(None)).changes.to_pylist()
    }
    views["0-5", ids[:20]] = (200, {"results": [{"userId": "101", "objectIds": ids[:20]}]})
    views["0-5", ids[20:]] = (403 if failure == "forbidden" else 400, {})
    if failure == "request_limit":
        monkeypatch.setattr(_http, "MAX_PAGES", 1)
    scan = delegated(known)
    batches = getattr(scan, kind)(None)
    if failure != "forbidden":
        with pytest.raises(ValueError, match=f"^{failure}$"):
            next(batches)
        return
    [batch] = batches
    assert scan._unread_counts() == {"forbidden": 1}
    if kind == "permissions":
        assert len(batch.documents) == 21 and all(not g.readers for g in batch.documents)
    else:
        assert not batch.users


@pytest.mark.parametrize("limited", ["list", "view"])
def test_object_rate_limit(hubspot, delegated, monkeypatch, limited):
    _, scope, views = hubspot
    scope.clear()
    scope["objects"] = [TICKETS]
    for token in ("Bearer test-token", "Bearer alice", "Bearer bob"):
        views[token, "tickets"] = (200, {"results": [TICKET]})
    views["0-5", ("12",)] = (200, {"results": [{"userId": "101", "objectIds": ["12"]}]})
    key = ("Bearer test-token", "tickets") if limited == "list" else ("0-5", ("12",))
    success = views[key]
    views[key] = (429, {})
    waits = []

    def retry(seconds):
        waits.append(seconds)
        views[key] = success

    monkeypatch.setattr("time.sleep", retry)
    [row] = next(delegated({}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    [grant] = next(delegated(known).permissions(None)).documents
    assert grant.readers == ("usr:profile:sales:101",)
    assert waits == [10]
