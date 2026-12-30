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
    assert (
        row["source_revision"] == "121111a9fc1c6f7e484095280b8e534f3c3850105d747544c52d8560b2da03a2"
    )
    assert content.cursor and len(content.cursor) == 32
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
        {"tables": ["*"]},
        {"exclude": []},
        {"exclude_fields": [NAME]},
        {"table_id": "Inventory"},
        {"fields": []},
        {"fields": FIELDS * 2},
        {"fields": [{"id": "Name", "label": "Name"}]},
        {"fields": [{"id": NAME, "label": " "}]},
    ]
    for invalid in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **invalid})

    scope = {"base_id": BASE, "tables": [TABLE]}
    Scope.parse(scope)
    for invalid in (
        {"table_id": TABLE},
        {"fields": FIELDS},
        {"tables": []},
        {"tables": ["*", TABLE]},
        {"tables": [TABLE, TABLE]},
        {"tables": [NAME]},
        {"exclude": [NAME]},
        {"exclude": [TABLE, TABLE]},
        {"exclude_fields": [TABLE]},
        {"exclude_fields": [NAME, NAME]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse({**scope, **invalid})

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


OTHER, NEW = "tbl00000000000003", "tbl00000000000004"
SCHEMA = f"/v0/meta/bases/{BASE}/tables"


def field(fid=NAME, kind="singleLineText", name="Name"):
    return {"id": fid, "type": kind, "name": name}


@pytest.fixture
def base(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _: None)
    for user in ("primary", "alice", "bob"):
        monkeypatch.setenv(user.upper(), user)
    tables = {TABLE: [field()], OTHER: [field(TAGS, "multipleSelects", "Štítky")]}
    pages = {TABLE: {"records": [record(1, **{NAME: "東京"})]}, OTHER: {"records": [record(2)]}}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            key = url.path.removeprefix(f"/v0/{BASE}/")
            calls.append((user, key, query.get("fields[]", [])))
            if url.path == SCHEMA and not query:
                schema = [{"id": t, "fields": fields} for t, fields in tables.items()]
                return self.send_json(200, pages.get((user, SCHEMA), {"tables": schema}))
            if "offset" in query:
                return self.send_json(403, {})
            page = pages.get((user, key), pages.get(key, 404))
            if isinstance(page, int):
                return self.send_json(page, {})
            self.send_json(200, page)

    with Serving(Handler) as server:

        def scan(known=None, *, sync=False, users=("alice", "bob"), **scope):
            known = known or {}
            chunks = iter([list(known.items())])
            profiles = [{"user_id": u, "token": {"env": u.upper()}} for u in users]
            source = dict(
                source_id="inventory",
                provider="airtable",
                permissions="sync" if sync else "fixed",
                readers=[] if sync else ["grp:ops"],
                settings={
                    "api_endpoint": server.endpoint,
                    "token": {"env": "PRIMARY"},
                    "profiles": profiles if sync else [],
                },
                scope={"base_id": BASE, "tables": ["*"], **scope},
                limits=asdict(testkit.DEFAULT_LIMITS),
            )
            return runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            )

        yield scan, tables, pages, calls


def test_discovery_and_confirmed_removals(base):
    scan, tables, pages, calls = base
    [batch] = scan().content(None)
    first, second = batch.changes.to_pylist()
    known = {r["root_id"]: r["source_revision"] for r in (first, second)}
    assert list(known) == [
        f"airtable:{BASE}:{TABLE}:{record(1)['id']}",
        f"airtable:{BASE}:{OTHER}:{record(2)['id']}",
    ]
    tables[TABLE].append(field(COUNT, "number", "Count"))
    pages[TABLE]["records"][0]["fields"][COUNT] = 0
    pages[TABLE]["records"].append(record(3))
    tables[NEW] = [field()]
    pages[NEW] = {"records": [record(4)]}
    [batch] = scan(known).content(batch.cursor)
    changed, added, new = batch.changes.to_pylist()
    assert changed["sections"][0]["text"] == "Name: 東京\n\nCount: 0"
    assert added["root_id"].endswith(record(3)["id"]) and new["project"] == NEW
    known.update({r["root_id"]: r["source_revision"] for r in (changed, added, new)})
    pages[TABLE]["records"].pop()
    del tables[NEW]
    calls.clear()
    [batch] = scan(known, exclude=[OTHER]).content(batch.cursor)
    assert [(r["op"], r["root_id"]) for r in batch.changes.to_pylist()] == [
        ("delete", root) for root in sorted([added["root_id"], second["root_id"], new["root_id"]])
    ]
    assert [key for _, key, _ in calls] == [SCHEMA, TABLE] * 2


@pytest.mark.parametrize("kind", ["content", "listing", "permissions", "members"])
@pytest.mark.parametrize(
    "scope",
    [None, {"tables": [TABLE, NEW]}, {"exclude": [NEW]}, {"exclude": [TABLE, OTHER]}],
    ids=["empty-schema", "missing-table", "missing-exclusion", "all-excluded"],
)
def test_uncertain_table_selection(base, kind, scope):
    scan, tables, _, calls = base
    [batch] = scan(sync=True).content(None)
    known = {r["root_id"]: r["source_revision"] for r in batch.changes.to_pylist()}
    if scope is None:
        tables.clear()
    calls.clear()
    # Even removing the last profile must not publish an uncertain membership list.
    users = () if kind == "members" else ("alice",)
    source = scan(known, sync=True, users=users, **(scope or {}))
    with pytest.raises(ValueError, match=r"^airtable_table_missing$"):
        next(getattr(source, kind)(None))
    assert calls == [("primary", SCHEMA, [])]


def test_discovered_fields(base):
    scan, tables, pages, calls = base
    tables[NEW] = [field()]
    kinds = [
        "barcode",
        "rollup",
        "formula",
        "checkbox",
        "date",
        "singleSelect",
        "count",
        "singleLineText",
        "multipleAttachments",
        "singleCollaborator",
        "multipleRecordLinks",
        "button",
        "futureType",
    ]
    ids = [f"fld{i:014}" for i in range(len(kinds))]
    tables[TABLE] = [field(fid, kind, kind) for fid, kind in zip(ids, kinds, strict=True)]
    # Even extra values returned by a proxy must stay out of the document.
    values = [
        {"text": "ABC", "type": "secret"},
        [1, 2],
        {"error": "secret"},
        True,
        "2026-03-01",
        "red",
        3,
        "secret",
        [{"url": "secret"}],
        {"name": "secret"},
        ["secret"],
        "secret",
        "secret",
    ]
    pages[TABLE] = {"records": [record(1, **dict(zip(ids, values, strict=True)))]}
    [batch] = scan(tables=[TABLE, OTHER], exclude=[OTHER], exclude_fields=[ids[7]]).content(None)
    [row] = batch.changes.to_pylist()
    assert row["sections"][0]["text"] == (
        "barcode: ABC\n\nrollup: 1, 2\ncheckbox: True\ndate: 2026-03-01\n"
        "singleSelect: red\ncount: 3"
    )
    assert calls == [("primary", SCHEMA, []), ("primary", TABLE, ids[:7])]


def test_unread_table_and_failed_page(base):
    scan, tables, pages, _ = base
    [batch] = scan().content(None)
    known = {r["root_id"]: r["source_revision"] for r in batch.changes.to_pylist()}
    pages[TABLE] = 403
    pages[OTHER] = {"records": [record(2, **{TAGS: ["nové"]})]}
    source = scan(known)
    [batch] = source.content(batch.cursor)
    [row] = batch.changes.to_pylist()
    assert row["op"] == "upsert" and row["project"] == OTHER
    assert source._unread_counts() == {"forbidden": 1}
    [listing] = scan(known).listing(None)
    assert list(listing.root_ids) == sorted(known)

    tables[OTHER].append(field(TAGS))
    with pytest.raises(ValueError, match="airtable_page_invalid"):
        list(scan(known).listing(None))
    tables[OTHER].pop()
    pages[TABLE] = {"records": []}
    pages[OTHER] = FULL
    pending = []
    with pytest.raises(ValueError, match="http_failure"):
        for batch in scan(known).content(None):
            pending.extend(batch.changes.to_pylist())
    assert pending and all(row["op"] == "upsert" for row in pending)
    with pytest.raises(ValueError, match="http_failure"):
        list(scan(known).listing(None))


def test_discovered_reader_access(base):
    scan, tables, pages, calls = base
    tables[TABLE].append(field(COUNT, "number", "Count"))
    pages[TABLE]["records"].append(record(3, **{NAME: "restricted", COUNT: 1}))
    [batch] = scan(sync=True).content(None)
    known = {r["root_id"]: r["source_revision"] for r in batch.changes.to_pylist()}
    pages["alice", TABLE] = {
        "records": [record(1, **{NAME: "東京"}), record(3, **{NAME: "restricted"})]
    }
    pages["bob", TABLE] = {"records": [pages[TABLE]["records"][1]]}
    pages["alice", OTHER] = 403
    [grants] = scan(known, sync=True).permissions(None)
    alice, bob = ("usr:profile:inventory:" + u for u in ("alice", "bob"))
    assert [d.readers for d in grants.documents] == [(alice,), (bob,), (bob,)]
    for user in ("alice", "bob"):
        assert calls.count((user, SCHEMA, [])) == 2
    pages[TABLE] = 403
    [revoked] = scan(known, sync=True).permissions(None)
    assert [d.readers for d in revoked.documents] == [(), (), (bob,)]


@pytest.mark.parametrize("scope", [{"tables": [TABLE, OTHER]}, {"tables": ["*"], "exclude": [NEW]}])
def test_reader_sees_only_one_table(base, scope):
    scan, tables, pages, calls = base
    tables[NEW] = [field()]
    pages["alice", SCHEMA] = {"tables": [{"id": TABLE, "fields": tables[TABLE]}]}
    [batch] = scan(sync=True, **scope).content(None)
    known = {r["root_id"]: r["source_revision"] for r in batch.changes.to_pylist()}
    [grants] = scan(known, sync=True, users=("alice",), **scope).permissions(None)
    [members] = scan(known, sync=True, users=("alice",), **scope).members(None)
    assert [d.readers for d in grants.documents] == [("usr:profile:inventory:alice",), ()]
    assert [u.id for u in members.users] == ["profile:inventory:alice"]
    assert {key for user, key, _ in calls if user == "alice"} == {SCHEMA, TABLE}
