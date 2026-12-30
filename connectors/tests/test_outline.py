"""Published Outline documents through the installed provider, HTTP and Arrow."""

import json
from dataclasses import asdict
from datetime import datetime
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors._snapshot import Document
from fyrr_connectors.config import ConfigError
from fyrr_connectors.outline.config import Scope, Settings

COLLECTION = "11111111-1111-4111-8111-111111111111"
DOCUMENT: dict = {
    "id": "22222222-2222-4222-8222-222222222222",
    "collectionId": COLLECTION,
    "publishedAt": "2026-02-01T10:00:00Z",
    "archivedAt": None,
    "deletedAt": None,
    "isCollectionDeleted": False,
    "title": "Příručka",
    "text": "## 修正\n\n**Krok 1**",
    "url": "/doc/prirucka-~2-0123456789",
    "updatedAt": "2026-02-02T10:00:00Z",
}
FIRST = [
    {
        **DOCUMENT,
        "id": f"33333333-3333-4333-8333-{i:012d}",
        "url": f"/doc/untitled-{i:010d}",
        "title": "",
    }
    for i in range(25)
]


PUBLIC = {"id": COLLECTION, "ownerId": None, "permission": "read"}
PRIVATE = {**PUBLIC, "id": FIRST[0]["id"], "permission": None}
PERSONAL = {**PUBLIC, "id": FIRST[1]["id"], "ownerId": DOCUMENT["id"]}
EXCLUDED = {**PUBLIC, "id": FIRST[2]["id"]}
ALL = {"collections": ["*"], "exclude": [EXCLUDED["id"]]}


def page(rows, offset=0, total=1, limit=25):
    return {
        "ok": True,
        "status": 200,
        "data": rows,
        "pagination": {
            "offset": offset,
            "limit": limit,
            "total": total,
            "nextPath": f"/api/documents.list?limit={limit}&offset={offset + limit}",
        },
    }


@pytest.fixture
def outline(monkeypatch):
    monkeypatch.setenv("OUTLINE_KEY", "synthetic-key")
    replies: list[dict] = []
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            calls.append(
                (self.path, self.headers.get("Authorization"), json.loads(self.read_body()))
            )
            if replies:
                self.send_json(200, replies.pop(0))
            else:
                self.send_json(400, {})

    with Serving(Handler) as server:

        def run(kind, *pages, known=None, scope=None):
            assert not replies
            replies.extend(pages)
            settings = {"api_endpoint": server.endpoint, "api_key": {"env": "OUTLINE_KEY"}}
            if scope is None:
                scope = {"collection_id": COLLECTION}
            if known is not None:
                chunks = iter([list(known.items())])
                source = dict(
                    source_id="docs",
                    provider="outline",
                    permissions="sync",
                    settings=settings,
                    scope=scope,
                    limits=asdict(testkit.DEFAULT_LIMITS),
                )
                return runtime.open_connector(
                    source, revision_view=(lambda roots: known, lambda: next(chunks, []))
                ).run(kind, None)
            return testkit.run_sync(
                "outline",
                kind,
                settings=settings,
                scope=scope,
                permissions="fixed",
                readers=["grp:handbook"],
            )

        yield run, calls, server.endpoint


def test_collection_scope():
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({"api_endpoint": "https://outline.example.org\n", "api_key": {"env": "KEY"}})
    for scope in (
        {},
        {"collection_id": COLLECTION + "\n"},
        {"collection_id": COLLECTION, "collections": ["*"]},
        {"collection_id": COLLECTION, "exclude": [COLLECTION]},
        {"collections": []},
        {"collections": ["*", COLLECTION]},
        {"collections": ["slug"]},
        {"collections": ["*"], "exclude": ["*"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)


def test_published_collection(outline):
    run, calls, origin = outline
    result = run("content", page(FIRST, total=26), page([DOCUMENT], offset=25, total=26))
    assert calls == [
        (
            "/api/documents.list",
            "Bearer synthetic-key",
            {
                "collectionId": COLLECTION,
                "statusFilter": ["published"],
                "sort": "createdAt",
                "direction": "ASC",
                "offset": offset,
                "limit": 25,
            },
        )
        for offset in (0, 25)
    ]
    [batch] = result.record_batches
    assert batch.num_rows == 26
    rows = result.documents[0]["body"]["changes"]
    assert rows[0]["metadata"]["title"] == "Untitled"
    doc = rows[-1]
    assert doc["root_id"] == "outline:document:" + DOCUMENT["id"]
    assert doc["readers"] == ["grp:handbook"]
    legacy = Document(
        doc["root_id"],
        "outline-document",
        origin + DOCUMENT["url"],
        DOCUMENT["title"],
        DOCUMENT["text"],
        project=COLLECTION,
        updated_at=datetime.fromisoformat(DOCUMENT["updatedAt"]),
    )
    assert doc["source_revision"] == legacy.upsert(("grp:handbook",), 1024).source_revision
    assert doc["sections"][0]["text"] == "Příručka\n\n## 修正\n\n**Krok 1**"
    assert doc["metadata"] == {
        "source_type": "outline-document",
        "source_uri": origin + DOCUMENT["url"],
        "title": DOCUMENT["title"],
        "updated_at": DOCUMENT["updatedAt"],
        "project": COLLECTION,
        "labels": [],
    }
    # The last document joined at the end after the first page.
    grown = [page(FIRST, total=26), page([{**FIRST[0], "id": COLLECTION}, DOCUMENT], 25, 27)]
    listing = run("reconcile", *grown, *grown).documents[-1]["body"]
    assert listing["complete"] and len(listing["root_ids"]) == 27
    renamed = page([{**DOCUMENT, "title": "Guide", "url": "/doc/guide-0123456789"}])
    listing = run("reconcile", renamed, renamed).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [doc["root_id"]]
    empty = page([], total=0)
    assert run("reconcile", empty, empty).documents[-1]["body"]["root_ids"] == []


def workspace(*collections):
    documents = [DOCUMENT] + [
        {**row, "collectionId": collection["id"]}
        for row, collection in zip(FIRST, collections, strict=False)
    ]
    return [
        page([PUBLIC, *collections], total=len(documents), limit=100),
        page(documents, total=len(documents), limit=100),
    ]


def test_workspace_collections(outline):
    run, calls, _ = outline
    later = {**PUBLIC, "id": FIRST[3]["id"]}
    pages = workspace(PRIVATE, PERSONAL, EXCLUDED)
    first = run("content", *pages, scope=ALL)
    [doc] = first.documents[0]["body"]["changes"]
    assert doc["metadata"]["project"] == COLLECTION
    assert [(path, body) for path, _, body in calls] == [
        ("/api/collections.list", {"limit": 100, "offset": 0}),
        (
            "/api/documents.list",
            {
                "limit": 100,
                "offset": 0,
                "statusFilter": ["published"],
                "sort": "createdAt",
                "direction": "ASC",
            },
        ),
    ]
    pages = workspace(PRIVATE, PERSONAL, EXCLUDED, later)
    result = run("content", *pages, scope=ALL)
    assert [r["metadata"]["project"] for r in result.documents[0]["body"]["changes"]] == [
        COLLECTION,
        later["id"],
    ]
    explicit = {**ALL, "collections": [PRIVATE["id"], EXCLUDED["id"]]}
    result = run("content", *pages, scope=explicit)
    [named] = result.documents[0]["body"]["changes"]
    assert named["metadata"]["project"] == PRIVATE["id"]


def test_workspace_pagination(outline):
    run, calls, _ = outline
    other = [{**PUBLIC, "id": f"55555555-5555-4555-8555-{i:012d}"} for i in range(100)]
    docs = [{**DOCUMENT, "id": c["id"], "collectionId": c["id"]} for c in other]
    result = run(
        "content",
        page(other, total=101, limit=100),
        page([PUBLIC], 100, 101, 100),
        page(docs, total=101, limit=100),
        page([DOCUMENT], 100, 101, 100),
        scope=ALL,
    )
    assert [(path, body["offset"]) for path, _, body in calls] == [
        (f"/api/{name}.list", offset)
        for name in ("collections", "documents")
        for offset in (0, 100)
    ]
    assert sum(batch.num_rows for batch in result.record_batches) == 101


def test_older_draft_published_during_walk(outline):
    run, calls, _ = outline
    docs = [{**DOCUMENT, "id": f"55555555-5555-4555-8555-{i:012d}"} for i in range(111)]
    collections = page([PUBLIC], limit=100)
    first = page(docs[:100], total=111, limit=100)
    # Publishing the oldest draft pushes the last row of page one onto page two.
    shifted = page(docs[99:], 100, 112, 100)
    result = run(
        "content",
        collections,
        first,
        shifted,
        page([DOCUMENT, *docs[:99]], total=112, limit=100),
        shifted,
        scope=ALL,
    )
    assert [body["offset"] for _, _, body in calls] == [0, 0, 100, 0, 100]
    roots = [root for batch in result.record_batches for root in batch["root_id"].to_pylist()]
    assert sorted(roots) == sorted("outline:document:" + row["id"] for row in [DOCUMENT, *docs])
    with pytest.raises(ValueError, match="outline_document_invalid"):
        run("content", collections, first, page(docs[99:110], 100, 111, 100), scope=ALL)


def test_unsafe_workspace_listing(outline):
    run, calls, _ = outline
    for field in ("ownerId", "permission"):
        partial = dict(PUBLIC)
        del partial[field]
        with pytest.raises(ValueError, match="outline_visibility_invalid"):
            run("content", page([partial], limit=100), scope=ALL)
    with pytest.raises(ValueError, match="outline_visibility_invalid"):
        run("content", page([{**PUBLIC, "permission": "unknown"}], limit=100), scope=ALL)
    assert all(path == "/api/collections.list" for path, _, _ in calls)
    known = {"outline:document:" + DOCUMENT["id"]: "indexed"}
    empty = page([], total=0, limit=100)
    collections = page([PUBLIC], limit=100)
    for failed in (
        [page([PUBLIC], total=2, limit=100)],
        [page([PUBLIC, PUBLIC], total=2, limit=100)],
        [collections, {**empty, "ok": False}],
        [collections, empty, collections, page([], total=1, limit=100)],
    ):
        with pytest.raises(ValueError, match=r"outline_(pagination|response)_invalid"):
            next(run("content", *failed, scope=ALL, known=known))


def test_deleted_during_walk(outline):
    run, _, _ = outline
    # Deleting the first document moves the last one behind the requested offset.
    shifted = [page(FIRST, total=26), page([], 25, 25)]
    stable = page([*FIRST[1:], DOCUMENT], total=25)
    result = run("content", *shifted, stable)
    rows = result.documents[0]["body"]["changes"]
    assert len(rows) == 26
    assert rows[-1]["root_id"] == "outline:document:" + DOCUMENT["id"]
    known = {rows[-1]["root_id"]: "indexed"}
    # A truncated restart must never confirm a pending deletion.
    with pytest.raises(ValueError, match="outline_pagination_invalid"):
        next(run("content", page([], total=0), *shifted, page(FIRST[1:], total=25), known=known))


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"collectionId": DOCUMENT["id"]}, "visibility"),
        ({"publishedAt": None}, "timestamp"),
        ({"archivedAt": DOCUMENT["updatedAt"]}, "visibility"),
        ({"deletedAt": DOCUMENT["updatedAt"]}, "visibility"),
        ({"isCollectionDeleted": True}, "visibility"),
        ({"draft": True}, "visibility"),
        ({"template": True}, "visibility"),
        ({"id": "slug"}, "document"),
        ({"url": "//other.example.org/doc/private"}, "document"),
        ({"text": None}, "document"),
        ({"updatedAt": "2026-01-01"}, "timestamp"),
    ],
)
def test_invalid_document_aborts_listing(outline, changes, error):
    run, _, _ = outline
    with pytest.raises(ValueError, match=f"^outline_{error}_invalid$"):
        run("reconcile", page([{**DOCUMENT, **changes}]))


@pytest.mark.parametrize(
    ("pages", "error"),
    [
        ([{**page([], total=0), "ok": False}], "response"),
        ([{**page([DOCUMENT]), "status": 403}], "response"),
        ([{**page([DOCUMENT]), "error": "partial"}], "response"),
        ([{**page([DOCUMENT]), "errors": ["partial"]}], "response"),
        ([{**page([DOCUMENT]), "pagination": {"offset": 0, "limit": 25}}], "pagination"),
        ([page([DOCUMENT], limit=24)], "pagination"),
        ([page(FIRST, total=_http.MAX_ENTRIES + 1)], "document_limit"),
        ([page([DOCUMENT], total=True)], "pagination"),
        ([page([DOCUMENT], total=2)], "pagination"),
        ([page([DOCUMENT], offset=1)], "pagination"),
        ([page(FIRST, total=28), page([DOCUMENT], offset=25, total=27)], "pagination"),
    ],
)
def test_incomplete_listing_fails(outline, pages, error):
    run, _, _ = outline
    code = error if error == "document_limit" else f"outline_{error}_invalid"
    with pytest.raises(ValueError, match=f"^{code}$"):
        run("reconcile", *pages)


def test_per_document_readers(outline, monkeypatch):
    run, calls, origin = outline
    active = {
        "id": "44444444-4444-4444-8444-444444444444",
        "isSuspended": False,
        "deletedAt": None,
        "lastActiveAt": DOCUMENT["updatedAt"],
    }
    pages = workspace(PRIVATE, PERSONAL, EXCLUDED)
    [batch] = run("content", *pages, scope=ALL, known={})
    public, private = batch.changes.to_pylist()
    assert private["project"] == PRIVATE["id"]
    known = {row["root_id"]: row["source_revision"] for row in (public, private)}
    passes = [*pages, page([active]), page([], total=0)]
    [grants] = run("permissions", *passes, *passes, scope=ALL, known=known)
    reader = f"usr:outline:{origin.split('://')[1]}:{active['id']}"
    assert {g.root_id: g.readers for g in grants.documents} == {
        public["root_id"]: (reader,),
        private["root_id"]: (),
    }
    calls.clear()
    hidden = [{**active, "id": row["id"], "isSuspended": True} for row in FIRST]
    hidden[0].update(isSuspended=False, lastActiveAt=None)
    hidden[1].update(isSuspended=False, deletedAt=DOCUMENT["updatedAt"])
    hidden[2].pop("isSuspended")
    hidden[3].update(isSuspended=False)
    hidden[3].pop("deletedAt")
    listing = page([DOCUMENT, FIRST[0]], total=2)
    responses = [
        listing,
        page(hidden, total=26),
        page([active], offset=25, total=26),
        page([], total=0),
    ]
    [batch] = run("content", listing, known={})
    rows = batch.changes.to_pylist()
    assert all(
        not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1" for row in rows
    )
    known = {row["root_id"]: row["source_revision"] for row in rows}
    [grants] = run("permissions", *responses, *responses, known=known)
    one, two = grants.documents
    assert one.root_id == "outline:document:" + DOCUMENT["id"]
    assert one.readers == (reader,)
    assert two.root_id == "outline:document:" + FIRST[0]["id"]
    assert not two.readers
    assert [data for path, _, data in calls if path == "/api/documents.users"] == [
        {"id": doc["id"], "offset": offset, "limit": 25}
        for doc, offset in ((DOCUMENT, 0), (DOCUMENT, 25), (FIRST[0], 0))
    ] * 2
    [members] = run("members", *responses, *responses, known=known)
    assert [user.id for user in members.users] == [reader[4:]]
    # The first document disappears while the second becomes readable.
    subset = [page([FIRST[0]]), page([active])]
    [batch] = run("permissions", *subset, *subset, known=known)
    assert {g.root_id: g.readers for g in batch.documents} == {
        one.root_id: (),
        two.root_id: (reader,),
    }
    for invalid_id in ("slug", 42):
        with pytest.raises(ValueError, match="outline_user_invalid"):
            next(run("permissions", listing, page([{**active, "id": invalid_id}]), known=known))
    with pytest.raises(ValueError, match="outline_timestamp_invalid"):
        next(run("permissions", listing, page([{**active, "lastActiveAt": "bad"}]), known=known))
    with pytest.raises(ValueError, match="outline_user_invalid"):
        next(run("permissions", listing, page([active, active], total=2), known=known))
    with pytest.raises(ValueError, match="outline_pagination_invalid"):
        next(
            run("permissions", *responses, listing, page([active]), page([], total=1), known=known)
        )
    # The users are not in the order they joined.
    grown = [page(hidden, total=26), page([active, {**active, "id": COLLECTION}], 25, 27)]
    with pytest.raises(ValueError, match="outline_pagination_invalid"):
        next(run("permissions", listing, *grown, known=known))

    calls.clear()
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 1)
        with pytest.raises(ValueError, match="request_limit"):
            next(run("permissions", listing, known=known))
        assert [path for path, _, _ in calls] == ["/api/documents.list"]
        [batch] = run("permissions", *subset, *subset, known=known)
        assert [grant.readers for grant in batch.documents] == [(), (reader,)]

    # Model each pass as a revision and a native reader set, or no eligible document.
    changed = page([{**DOCUMENT, "text": "Redacted"}])
    [replacement] = run("content", changed, known={})
    [row] = replacement.changes.to_pylist()
    full, redacted = known[one.root_id], row["source_revision"]
    assert full != redacted
    empty = page([], total=0)
    views = [
        (page([DOCUMENT]), full, (reader,)),
        (page([DOCUMENT]), full, ()),
        (changed, redacted, (reader,)),
        (changed, redacted, ()),
        (empty, None, ()),
        (page([{**DOCUMENT, "text": "\0"}]), None, ()),
    ]
    for published, first, second in product((full, redacted, "stale", None), views, views):
        durable = {one.root_id: published} if published else {}
        pages = []
        expected = []
        for documents, revision, readers in (first, second):
            pages.append(documents)
            if published and revision == published:
                pages.append(page([active]) if readers else empty)
                expected.append(readers)
            else:
                expected.append(())
        scan = run("permissions", *pages, known=durable)
        if expected[0] != expected[1]:
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(scan)
            continue
        grants = [grant for batch in scan for grant in batch.documents]
        assert [grant.root_id for grant in grants] == list(durable)
        if published:
            [grant] = grants
            assert grant.readers == expected[0]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{published}:") == bool(
                grant.readers
            )

    current = {one.root_id: full}
    [delete] = run("content", empty, empty, known=current)
    [row] = delete.changes.to_pylist()
    assert row["root_id"] == one.root_id and row["op"] == "delete"
