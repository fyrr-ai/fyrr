"""Bounded checks over the content, reconcile and permission iterators."""

import json
from dataclasses import replace
from datetime import datetime, tzinfo
from itertools import product

import pytest

from fyrr_connectors import NoConfig, SourceContext, testkit
from fyrr_connectors._snapshot import Document, Snapshot
from fyrr_connectors.arrow import document_changes, rows_to_json


class Scan(Snapshot):
    def __init__(self, *walks, known=None, readers=("grp:docs",)):
        self.walks = iter(walks)
        known = known if known is not None else {"a": "old", "b": "old"}
        pages = iter([list(known.items())])
        super().__init__(
            SourceContext(
                source_id="docs",
                permissions="fixed",
                readers=readers,
                settings=NoConfig(),
                scope=NoConfig(),
                limits=replace(testkit.DEFAULT_LIMITS, max_rows=1),
                next_revisions=lambda: next(pages, []),
                lookup_revisions=lambda roots: {key: known[key] for key in roots},
            )
        )

    def documents(self):
        for root in next(self.walks):
            if root == "!":
                raise ValueError("lost_page")
            yield Document(root, "page", f"https://example.org/{root}", "Úvod", root)


def test_only_confirmed_absence_can_delete(monkeypatch):
    from fyrr_connectors import _snapshot

    scan = Scan("a")
    scan.context = replace(scan.context, permissions="sync")
    with pytest.raises(ValueError, match="fixed_readers_required"):
        list(scan.content(None))
    missing = Scan("", "")
    missing.context = replace(missing.context, lookup_revisions=None)
    with pytest.raises(ValueError, match="revision_view_unavailable"):
        list(missing.content(None))
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "MAX_ENTRIES", 1)
        with pytest.raises(ValueError, match="invalid_snapshot"):
            list(Scan("aa", known={}).content(None))
        with pytest.raises(ValueError, match="document_limit"):
            list(Scan("ab", known={}).content(None))
        # The index can hold more than one walk may find: "b" replaced "a" in a run that failed.
        [_, last] = Scan("b", "b").content(None)
        assert last.changes.to_pylist()[0]["root_id"] == "a"

    # All subsets of two IDs, reorder, duplicate and failure before or after a page.
    walks = ("", "a", "b", "ab", "ba", "aa", "!", "a!")
    for first, second in product(walks, repeat=2):
        complete = first in walks[:5] and second in walks[:5]
        deleted: set[str] = set()
        listed: list[str] = []
        try:
            for batch in Scan(first, second).content(None):
                for row in batch.changes.to_pylist():
                    if row["op"] == "delete":
                        deleted.add(row["root_id"])
        except ValueError:
            assert not complete
        assert deleted == (set("ab") - set(first + second) if complete else set())
        try:
            for part in Scan(first, second).listing(None):
                listed.extend(part.root_ids)
                assert part.complete == part.last
        except ValueError:
            assert not complete
        else:
            assert complete and listed == sorted(set(first + second))

    # A failure in either walk leaves the first walk's upserts and no deletes.
    for walks in (("a!",), ("a", "!"), ("abc!",)):
        scan = Scan(*walks)
        scan.context = replace(scan.context, limits=replace(scan.context.limits, max_rows=2))
        batches = []
        with pytest.raises(ValueError, match="lost_page"):
            batches.extend(scan.content(None))
        rows = [row for batch in batches for row in batch.changes.to_pylist()]
        assert [(row["op"], row["root_id"]) for row in rows] == [
            ("upsert", root) for root in walks[0].rstrip("!")
        ]


def test_every_durable_prefix_replays_once_and_reader_changes_republish():
    # Revision lookups can reorder live roots and omit a pending delete.
    empty = Scan("", "", known={"a": "old", "b": "old", "c": "old"})
    empty.context = replace(empty.context, lookup_revisions=lambda roots: {"c": "old", "a": "old"})
    assert [b.changes.to_pylist()[0]["root_id"] for b in empty.content(None)] == ["a", "c"]

    for walk in ("", "a", "b", "ab", "ba"):
        original = list(Scan(walk, walk).content(None))
        assert len(original) == 2
        for cut in range(3):
            known = {"a": "old", "b": "old"}
            for batch in original[:cut]:
                [row] = batch.changes.to_pylist()
                if row["op"] == "delete":
                    del known[row["root_id"]]
                else:
                    known[row["root_id"]] = row["source_revision"]
            cursor = original[cut - 1].cursor if cut else None
            replay = Scan(walk, walk, known=known).content(cursor)
            assert [b.changes for b in replay] == [b.changes for b in original[cut:]]
        changed = Scan(walk, known=known, readers=("grp:other",))
        assert len(list(changed.content(cursor))) == len(walk)


def test_quarantine_respects_utf8_document_and_arrow_batch_limits():
    # The title is five bytes. Two separators and a four-byte body make eleven.
    for size, expected in ((11, "Úvod\n\n🦊"), (10, "\0")):
        scan = Scan("🦊", known={})
        scan.context = replace(
            scan.context, limits=replace(scan.context.limits, document_max_bytes=size)
        )
        [batch] = scan.content(None)
        [row] = batch.changes.to_pylist()
        assert row["sections"][0]["text"] == expected
        if size == 11:
            limit = batch.changes.get_total_buffer_size() - 1
    scan = Scan("🦊", known={})
    scan.context = replace(scan.context, limits=replace(scan.context.limits, max_bytes=limit))
    [batch] = scan.content(None)
    assert batch.changes.to_pylist()[0]["sections"][0]["text"] == "\0"
    # JSON can carry half of an emoji.
    half = Document("a", "page", "https://example.org/a", "Cut \ud83e", "\udd8a", project="\ud83e")
    [row] = document_changes([half.upsert((), 8)]).to_pylist()
    assert (row["title"], row["project"]) == ("Cut ?", "?")
    assert row["sections"][0]["text"] == "Cut ?\n\n?"


def test_preparation_budget_includes_prior_revision_and_whole_utf8_chunks():
    prior = 'old"revision'
    scan = Scan(known={"a": prior})
    # Exactly 32 KiB including the two newlines. The first 16 KiB cut lands
    # inside a character or after a paragraph break, so both need three chunks.
    for text in ("文" * 10_922, "a" * 9000 + "\n\n" + "b" * 23_764):
        doc = Document("a", "page", "https://example.org/a", "", text)
        change = replace(scan._document_change(doc), expected_prior_revision=prior)
        [value] = rows_to_json(document_changes([change]))
        size = len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())
        for record in (2048, 4096):  # Keyword-only, then 1024 float16 dimensions.
            exact = size + 3 * record
            for budget in (exact, exact - 1):
                limits = replace(scan.context.limits, record_bytes=record, change_max_bytes=budget)
                scan.context = replace(scan.context, limits=limits)
                assert scan._readable(doc) == (budget == exact)


def test_a_document_without_room_for_its_url_is_skipped(monkeypatch):
    for length, expected in ((4096, ["a", "b"]), (4097, ["b"])):
        scan = Scan("b", "b", "b", known={})
        page = Document("a", "page", "https://example.org/".ljust(length, "a"), "Úvod", "a")
        others = scan.documents
        monkeypatch.setattr(scan, "documents", lambda page=page, rest=others: [page, *rest()])
        changes = [row for batch in scan.content(None) for row in batch.changes.to_pylist()]
        assert [row["root_id"] for row in changes] == expected
        assert [root for part in scan.listing(None) for root in part.root_ids] == expected


if __name__ == "__main__":
    # Record both reads and the two public outputs for Everystate conformance.
    import sys

    walks = ("a", "a!" if "--partial" in sys.argv else "a")
    trace: list[dict] = [{"state": {"pass": 1}}]

    class Traced(Scan):
        def documents(self):
            if len(trace) > 1:
                trace.append({"action": "Confirm"})
            try:
                for doc in super().documents():
                    trace.append({"action": "Read", "state": {"seen": [doc.root_id]}})
                    yield doc
            except ValueError:
                trace.append({"action": "Fail"})
                raise

    removed: list[str] = []
    complete = False
    try:
        for batch in Traced(*walks).content(None):
            removed.extend(
                row["root_id"] for row in batch.changes.to_pylist() if row["op"] == "delete"
            )
    except ValueError as error:
        if str(error) != "lost_page":
            raise
    try:
        for listing in Scan(*walks).listing(None):
            complete |= listing.complete
    except ValueError as error:
        if str(error) != "lost_page":
            raise
    trace.append({"action": "Finish", "state": {"removed": removed, "complete": complete}})
    print(json.dumps(trace))


def test_permissions_revoke_missing_roots_even_before_content_deletion(monkeypatch):
    from fyrr_connectors import _snapshot
    from fyrr_connectors._snapshot import Grant, SyncedSnapshot

    # The four documents of a full source. The index holds a fifth.
    monkeypatch.setattr(_snapshot, "MAX_ENTRIES", 4)

    class Access(SyncedSnapshot):
        def documents(self):
            yield current
            yield quarantined
            yield large
            yield Document("changed", "page", "https://example.org/c", "New", "Redacted")

        def access(self):
            return {
                root: Grant(revision, ("usr:one", "usr:two"))
                for root, revision in self._access_revisions().items()
            }

    current = Document(
        "a",
        "page",
        "https://example.org/a",
        "Title",
        "Text",
        updated_at=datetime.fromisoformat("2026-03-01T04:30:00-05:30"),
    )
    published = replace(current, updated_at=datetime.fromisoformat("2026-03-01T10:00:00Z"))
    quarantined = Document("invalid", "page", "https://example.org/i", "Broken", "\0")
    large = Document("large", "page", "https://example.org/l", "Large", "x" * 4000)
    known = {
        "large": large.upsert((), 4096).source_revision,
        "a": published.upsert((), 4096).source_revision,
        "b": "gone",
        "changed": "old",
        "invalid": quarantined.upsert((), 4096).source_revision,
    }

    def scan():
        context = Scan(known=known).context
        # The text fits, but with metadata and the revision proof its Arrow row does not.
        limits = replace(context.limits, max_bytes=4096, document_max_bytes=4096)
        return Access(replace(context, permissions="sync", readers=(), limits=limits))

    content = scan()
    content.context = replace(content.context, next_revisions=None)
    [row] = next(content.content(None)).changes.to_pylist()
    assert row["permission_revision"] == "fyrr:require-proof:v1" and not row["readers"]
    fixed = scan()
    fixed.context = replace(fixed.context, permissions="fixed")
    assert not list(fixed.permissions(None)) and not list(fixed.members(None))

    parts = list(scan().permissions(None))
    assert parts[0].documents[0].permission_revision.startswith(f"fyrr:proof:v1:{known['a']}:")
    assert [(d.root_id, d.readers) for part in parts for d in part.documents] == [
        ("a", ("usr:one", "usr:two")),
        ("b", ()),
        ("changed", ()),
        ("invalid", ()),
        ("large", ()),
    ]
    one, two = scan().members(None)
    assert one.snapshot_id == two.snapshot_id and not one.last and two.last and two.part == 1
    assert [u.id for u in [*one.users, *two.users]] == ["one", "two"]

    current = replace(current, updated_at=datetime.fromisoformat("2026-03-01T11:00:00.001+01:00"))
    assert not next(scan().permissions(None)).documents[0].readers

    class UnknownOffset(tzinfo):
        def utcoffset(self, dt):
            return None

    with pytest.raises(ValueError, match="timezone-aware"):
        replace(current, updated_at=datetime(2026, 3, 1, tzinfo=UnknownOffset())).upsert((), 4096)

    # A custom renderer can supply grants without using _access_revisions().
    stale = {"a": Grant("other", ("usr:old",)), "new": Grant("v1", ("usr:new",))}
    custom = scan()
    custom.access = lambda: stale
    assert {
        d.root_id: d.readers for p in custom.permissions(None) for d in p.documents
    } == dict.fromkeys(known, ())
    custom = scan()
    custom.access = lambda: stale
    assert not any(part.users for part in custom.members(None))
    custom = scan()
    custom.access = lambda: {"a": Grant("", ("usr:one",))}
    with pytest.raises(ValueError, match="source_revision is empty"):
        list(custom.permissions(None))
    for readers, error in (
        (("grp:wrong",), "invalid_permission_reader"),
        (("usr:one", "usr:one"), "invalid_permission_readers"),
        (("usr:one",), "unstable_permissions"),
    ):
        custom = scan()
        passes = iter([{"a": Grant(known["a"], readers)}, {}])
        custom.access = lambda passes=passes: next(passes)
        with pytest.raises(ValueError, match=error):
            list(custom.permissions(None))


def test_permission_grants_need_both_passes():
    from fyrr_connectors._snapshot import Grant, SyncedSnapshot

    known = {"a": "one", "b": "two"}

    class Access(SyncedSnapshot):
        def access(self):
            return {root: Grant(known[root], readers) for root, readers in next(passes) if readers}

    # Every way in which two passes can see the readers of two documents.
    readers = ((), ("usr:one",), ("usr:two",), ("usr:one", "usr:two"))
    views = [tuple(zip(known, seen, strict=True)) for seen in product(readers, repeat=2)]
    for first, second in product(views, repeat=2):
        both = {
            root: tuple(reader for reader in seen if reader in earlier)
            for (root, earlier), (_, seen) in zip(first, second, strict=True)
        }
        found = [{reader for _, seen in view for reader in seen} for view in (first, second)]
        for kind in ("permissions", "members"):
            passes = iter((first, second))
            context = replace(Scan(known=known).context, permissions="sync", readers=())
            batches = getattr(Access(context), kind)(None)
            if found[0] != found[1]:
                # A reader missing from one pass can be a failed read.
                with pytest.raises(ValueError, match="unstable_permissions"):
                    next(batches)
            elif kind == "permissions":
                grants = [grant for batch in batches for grant in batch.documents]
                assert {grant.root_id: grant.readers for grant in grants} == both
            else:
                users = ["usr:" + user.id for batch in batches for user in batch.users]
                assert users == sorted(found[0])

    # Without the writer's revisions the passes can find two of one document.
    unknown = Access(replace(context, next_revisions=None))
    passes = iter([{"a": Grant(revision, ("usr:one",))} for revision in ("one", "two")])
    unknown.access = lambda: next(passes)
    assert not any(g.readers for batch in unknown.permissions(None) for g in batch.documents)
