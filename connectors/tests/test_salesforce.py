"""Salesforce collection retrieval through HTTP, provider discovery and Arrow."""

import json
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.salesforce.config import Scope

IDS = [f"001{i:012}AAA" for i in range(3)]
FIELDS = ["Name", "Score__c", "Active__c"]
SCOPE = {"object_name": "Account", "record_ids": IDS, "fields": FIELDS}
RECORD = {
    "attributes": {"type": "Account", "url": "https://untrusted.invalid/"},
    "Id": IDS[0],
    "Name": "東京 🦊",
    "Score__c": 0,
    "Active__c": False,
}


USERS = {name: f"005{i:012}AAA" for i, name in enumerate(("primary", "alice", "bob"))}
SECOND = {**RECORD, "Id": IDS[2], **dict.fromkeys(FIELDS)}
FULL = [RECORD, None, SECOND]


@pytest.fixture
def salesforce(monkeypatch):
    identities = {}
    for name, user in USERS.items():
        monkeypatch.setenv("FYRR_TEST_" + name.upper(), name)
        identities[name] = {
            "user_id": user,
            "organization_id": "00D000000000001EAA",
            "active": True,
        }
    views = {"primary": (200, FULL)}

    class Handler(JsonHandler):
        def user(self):
            return self.headers["Authorization"].removeprefix("Bearer ")

        def do_GET(self):
            if self.path != "/services/oauth2/userinfo":
                return self.send_json(400, {})
            self.send_json(200, identities[self.user()])

        def do_POST(self):
            if self.path != "/services/data/v64.0/composite/sobjects/Account" or json.loads(
                self.read_body()
            ) != {"ids": IDS, "fields": ["Id", *FIELDS]}:
                return self.send_json(400, {})
            self.send_json(*views.get(self.user(), (403, {})))

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_TEST_PRIMARY"}}
        yield settings, views, identities


def fixed(salesforce, kind):
    settings, _, _ = salesforce
    return testkit.run_sync(
        "salesforce", kind, settings=settings, scope=SCOPE, readers=["grp:sales"]
    ).documents[0]["body"]


def test_selected_records_and_fields(salesforce):
    settings, _, _ = salesforce
    endpoint = settings["api_endpoint"]
    row, fallback = fixed(salesforce, "content")["changes"]
    assert row["root_id"] == f"salesforce:Account:{IDS[0]}"
    assert row["readers"] == ["grp:sales"]
    assert row["metadata"] == {
        "title": "Name: 東京 🦊",
        "source_uri": f"{endpoint}/{IDS[0]}",
        "source_type": "salesforce-record",
        "project": "Account",
        "labels": [],
    }
    assert row["sections"][0]["text"] == "Name: 東京 🦊\n\nScore__c: 0\nActive__c: False"
    assert fallback["sections"][0]["text"] == IDS[2]
    listing = fixed(salesforce, "reconcile")
    assert listing["root_ids"] == [row["root_id"], fallback["root_id"]]


@pytest.mark.parametrize(
    ("response", "error"),
    [
        ({"records": [], "done": True, "totalSize": 0}, "collection"),
        ([RECORD], "collection"),
        ([None, False, None], "record"),
        ([RECORD, None, RECORD], "record"),
        ([{**RECORD, "Id": "001000000000099AAA"}, None, None], "record"),
        ([{**RECORD, "attributes": {"type": "Contact"}}, None, None], "record"),
        ([{**RECORD, "Private__c": "private"}, None, None], "record"),
        ([{k: v for k, v in RECORD.items() if k != "Name"}, None, None], "record"),
        ([{**RECORD, "Score__c": {"private": 1}}, None, None], "field"),
        ([{**RECORD, "Name": float("inf")}, None, None], "field"),
    ],
)
def test_invalid_collection_aborts_listing(salesforce, response, error):
    _, views, _ = salesforce
    views["primary"] = (200, response)
    with pytest.raises(ValueError, match=f"^salesforce_{error}_invalid$"):
        fixed(salesforce, "reconcile")


def test_scope():
    cases: list[dict[str, object]] = [
        {"object_name": "../Account"},
        {"record_ids": []},
        {"record_ids": IDS * 2},
        {"record_ids": [IDS[0][:-1] + "'"]},
        {"fields": []},
        {"fields": ["Id"]},
        {"fields": ["name", "Name"]},
        {"fields": ["Owner.Name"]},
        {"fields": ["Name FROM Account"]},
        {"query": "SELECT Id FROM Contact"},
    ]
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})


def test_personal_records_and_fields(salesforce, monkeypatch):
    settings, views, identities = salesforce
    profiles = [
        {"user_id": USERS[name], "access_token": {"env": "FYRR_TEST_" + name.upper()}}
        for name in ("alice", "bob")
    ]
    settings["profiles"] = profiles
    source = {
        "source_id": "sales",
        "provider": "salesforce",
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

    states = {
        "full": (200, FULL),
        "changed": (200, [{**RECORD, "Score__c": None}, None, SECOND]),
        "absent": (200, [None, None, SECOND]),
        "short": (200, [RECORD, None]),
        "partial": (206, FULL),
        "missing field": (200, [RECORD, None, {"Id": IDS[2]}]),
        "denied": (403, {}),
    }
    revisions = {}
    for state in ("full", "changed"):
        views["primary"] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
    first, second = [f"salesforce:Account:{key}" for key in (IDS[0], IDS[2])]
    assert revisions["full"][first] != revisions["changed"][first]
    assert revisions["full"][second] == revisions["changed"][second]
    published = {**revisions, "stale": {first: "old", second: "old"}}
    views["bob"] = states["absent"]
    alice, bob = (f"usr:profile:sales:{USERS[user]}" for user in ("alice", "bob"))

    # Only the first record changes. A failed collection proves neither record.
    complete = ("full", "changed", "absent")
    for primary, personal, indexed in product(complete, states, published):
        views["primary"], views["alice"] = states[primary], states[personal]
        known = published[indexed]
        grants = next(scan(known).permissions(None)).documents
        expected = {
            first: (alice,) if primary == personal == indexed else (),
            second: () if indexed == "stale" else (alice, bob) if personal in complete else (bob,),
        }
        assert {g.root_id: g.readers for g in grants} == expected
        for g in grants:
            prefix = f"fyrr:proof:v1:{known[g.root_id]}:"
            assert g.permission_revision.startswith(prefix) == bool(g.readers)

    known = revisions["full"]
    views["primary"] = views["alice"] = states["full"]
    for change in (
        {"user_id": USERS["primary"]},
        {"user_id": USERS["bob"]},
        {"organization_id": "00D000000000002EAA"},
        {"active": False},
        {"partial": True},
    ):
        with monkeypatch.context() as patch:
            patch.setitem(identities, "alice", {**identities["alice"], **change})
            assert [g.readers for g in next(scan(known).permissions(None)).documents] == [
                (),
                (bob,),
            ]
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", USERS["primary"])
        patch.setitem(identities, "alice", identities["primary"])
        assert [u.id for u in next(scan(known).members(None)).users] == [bob[4:]]
    for key, value, reason in (
        ("user_id", "alice", "Salesforce user ID"),
        ("user_id", USERS["bob"], "duplicate user ID"),
        ("access_token", settings["access_token"], "dedicated token"),
    ):
        with monkeypatch.context() as patch, pytest.raises(ConfigError, match=reason):
            patch.setitem(profiles[0], key, value)
            scan(known)
    with monkeypatch.context() as patch, pytest.raises(ConfigError, match="dedicated token"):
        patch.setenv("FYRR_TEST_ALICE", "primary ")
        next(scan(known).permissions(None))
    views["primary"] = states["short"]
    with pytest.raises(ValueError, match="salesforce_collection_invalid"):
        next(scan(known).permissions(None))
    source["limits"]["max_rows"] = 1
    views["primary"] = states["missing field"]
    with pytest.raises(ValueError, match="salesforce_record_invalid"):
        next(scan({}).content(None))
    views["primary"] = states["absent"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == first
    profiles.clear()
    assert not any(g.readers for b in scan(known).permissions(None) for g in b.documents)
