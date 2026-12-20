"""Airtable record projection and pagination through HTTP and the Arrow contract."""

from dataclasses import asdict
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.airtable.config import Scope, Settings
from fyrr_connectors.config import ConfigError

BASE = "app00000000000001"
TABLE = "tbl00000000000002"
NAME, TAGS, COUNT = [f"fld{i:014}" for i in range(3)]
FIELDS = [
    {"id": NAME, "label": "Name"},
    {"id": TAGS, "label": "Štítky"},
    {"id": COUNT, "label": "Count"},
]
SCOPE = {"base_id": BASE, "table_id": TABLE, "fields": FIELDS}
OFFSET = "itr+/=rec&fields[]=private"


def record(index, **fields):
    return {"id": f"rec{index:014}", "fields": fields, "createdTime": "2026-03-01T10:00:00Z"}


FULL = {"records": [record(i) for i in range(100)], "offset": OFFSET}


@pytest.fixture
def airtable(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_AIRTABLE", "test-token")
    responses: list[tuple[list[str], object]] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            expected = {
                "pageSize": ["100"],
                "fields[]": [NAME, TAGS, COUNT],
                "returnFieldsByFieldId": ["true"],
            }
            if (
                url.path != f"/v0/{BASE}/{TABLE}"
                or self.headers.get("Authorization") != "Bearer test-token"
                or not responses
                or query.pop("offset", []) != responses[0][0]
                or query != expected
            ):
                return self.send_json(400, {})
            if responses[0][1] == 429:
                responses.pop(0)
                return self.send_json(429, {})
            self.send_json(200, responses.pop(0)[1])

    with Serving(Handler) as server:

        def run(kind, *pages):
            for i, page in enumerate(pages):
                responses.append(([OFFSET] if i else [], page))
            return testkit.run_sync(
                "airtable",
                kind,
                settings={"api_endpoint": server.endpoint, "token": {"env": "FYRR_TEST_AIRTABLE"}},
                scope=SCOPE,
                readers=["grp:ops"],
            )

        yield run


def test_selected_fields_and_offset(airtable, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    last = record(100, **{COUNT: 0, NAME: "東京", TAGS: ["kůň", "🦊"]})
    content = airtable("content", FULL, 429, {"records": [last]})
    assert waits == [0.2, 0.2, 30]
    changes = content.documents[0]["body"]["changes"]
    assert len(changes) == 101
    assert changes[0]["sections"][0]["text"] == record(0)["id"]
    row = changes[-1]
    assert row["root_id"] == f"airtable:{BASE}:{TABLE}:{last['id']}"
    assert row["readers"] == ["grp:ops"]
    assert row["metadata"] == {
        "title": "Name: 東京",
        "source_uri": f"https://airtable.com/{BASE}/{TABLE}/{last['id']}",
        "source_type": "airtable-record",
        "project": TABLE,
        "labels": [],
    }
    assert row["sections"][0]["text"] == "Name: 東京\n\nŠtítky: kůň, 🦊\nCount: 0"


@pytest.mark.parametrize(
    ("pages", "error"),
    [
        ([{"records": [], "error": {}}], "page_invalid"),
        ([{"records": [record(1)], "offset": OFFSET}], "pagination_invalid"),
        ([{**FULL, "offset": None}], "pagination_invalid"),
        ([FULL, FULL], "pagination_invalid"),
        ([FULL, {"records": []}], "pagination_invalid"),
        ([{"records": [{"id": "../other", "fields": {}}]}], "record_invalid"),
        ([{"records": [record(1, private="secret")]}], "record_invalid"),
        ([{"records": [record(1, **{TAGS: [{"url": "private"}]})]}], "cell_invalid"),
        ([{"records": [record(1, **{COUNT: float("inf")})]}], "cell_invalid"),
    ],
)
def test_incomplete_listing_fails(airtable, pages, error):
    with pytest.raises(ValueError, match=f"^airtable_{error}$"):
        airtable("reconcile", *pages)


def test_scope():
    cases: list[dict[str, object]] = [
        {"base_id": BASE + "/other"},
        {"table_id": "Inventory"},
        {"fields": []},
        {"fields": FIELDS * 2},
        {"fields": [{"id": "Name", "label": "Name"}]},
        {"fields": [{"id": NAME, "label": " "}]},
    ]
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})

    alice = {"user_id": "alice", "token": {"env": "ALICE"}}
    for other, error in (
        ({"user_id": "alice", "token": {"env": "BOB"}}, "duplicate user ID"),
        ({"user_id": "bob", "token": {"env": "ALICE"}}, "dedicated token"),
        ({"user_id": "bob", "token": {"env": "MAIN"}}, "dedicated token"),
    ):
        with pytest.raises(ConfigError, match=error):
            Settings.parse({"token": {"env": "MAIN"}, "profiles": [alice, other]})


def test_delegated_records(monkeypatch):
    profiles = []
    for user in ("alice", "stale", "partial"):
        env = "FYRR_TEST_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "token": {"env": env}})
    monkeypatch.setenv("FYRR_TEST_PRIMARY", "primary")
    rows = [record(0), record(1, **{NAME: "Old"}), record(2, **{COUNT: 1})]
    seen = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers["Authorization"]
            seen.append(auth)
            if auth == "Bearer partial":
                if "offset=" in self.path:
                    return self.send_json(403, {})
                return self.send_json(200, FULL)
            if auth == "Bearer stale":
                return self.send_json(200, {"records": [rows[1]]})
            if auth == "Bearer alice":
                # Alice sees the first row and a redacted third row.
                return self.send_json(200, {"records": [rows[0], record(2)]})
            if auth == "Bearer primary":
                return self.send_json(200, {"records": rows})
            self.send_json(403, {})

    with Serving(Handler) as server:
        source = {
            "provider": "airtable",
            "source_id": "inventory",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "token": {"env": "FYRR_TEST_PRIMARY"},
                "profiles": profiles,
            },
            "scope": SCOPE,
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        [content] = runtime.open_connector(source).content(None)
        published = content.changes.to_pylist()
        assert seen == ["Bearer primary"]
        assert all(
            not c["readers"] and c["permission_revision"] == "fyrr:require-proof:v1"
            for c in published
        )
        known = {c["root_id"]: c["source_revision"] for c in published}
        rows[1] = record(1, **{NAME: "New"})

        def scan():
            pages = iter([list(known.items())])
            return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

        seen.clear()
        [batch] = scan().permissions(None)
        grant, stale, redacted = batch.documents
        assert [d.root_id for d in batch.documents] == sorted(known)
        assert grant.readers == ("usr:profile:inventory:alice",)
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{known[grant.root_id]}:")
        assert not stale.readers and not redacted.readers
        assert seen.count("Bearer primary") == seen.count("Bearer alice") == 2
        assert seen.count("Bearer partial") == 4
        [members] = scan().members(None)
        assert [u.id for u in members.users] == ["profile:inventory:alice"]

        seen.clear()
        monkeypatch.setenv("FYRR_TEST_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            list(scan().permissions(None))
        assert not seen
