"""Drive installed file providers with the writer's durable revision view."""

from dataclasses import asdict

import pytest

from fyrr_connectors import _snapshot, runtime, testkit
from fyrr_connectors.arrow import rows_to_json


def scan(
    provider, settings, scope, known, *, readers=("grp:testkit",), full=False, related_cursors=()
):
    source = dict(
        source_id="docs",
        provider=provider,
        settings=settings,
        scope=scope,
        permissions="fixed" if readers else "sync",
        readers=readers,
        full=full,
        related_cursors=related_cursors,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    batches = iter([list(known.items())])
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(batches, []))
    )


def check_content(monkeypatch, provider, settings, scope, calls, lists, edit, rename):
    known = {}

    def run(**kwargs):
        calls.clear()
        batches = scan(provider, settings, scope, known, **kwargs).content(None)
        return [row for batch in batches for row in batch.changes.to_pylist()]

    [first] = run()
    root = first["root_id"]
    known[root] = first["source_revision"]
    assert len(calls) == lists + 1
    assert not run()
    assert len(calls) == lists
    assert not run(full=True)
    assert len(calls) == lists + 1
    [other] = run(readers=["grp:other"])
    assert other["readers"] == ["grp:other"] and len(calls) == lists + 1
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "EXTRACTION_VERSION", "next")
        [fresh] = run()
        assert fresh["source_revision"] != known[root] and len(calls) == lists + 1
    edit()
    [changed] = run()
    assert changed["root_id"] == root and changed["source_revision"] != known[root]
    assert len(calls) == lists + 1
    known[root] = changed["source_revision"]
    rename()
    moved, gone = run()
    assert moved["root_id"] != root and moved["source_uri"] != first["source_uri"]
    assert gone["op"] == "delete" and gone["root_id"] == root
    assert len(calls) == 2 * (lists + 1)


def only_quarantined(provider, settings, scope):
    """The writer gets the marker before the scan fails, without a deletion."""
    batches = scan(provider, settings, scope, {}).content(None)
    [change] = rows_to_json(next(batches).changes)
    assert change["sections"] == [{"text": "\0"}]
    with pytest.raises(ValueError, match="no_readable_items"):
        next(batches)
    return change


def check_quarantine(provider, settings, scope, calls, expected, recover, deny):
    known = {}
    cursor = None

    def source(full=False):
        return scan(provider, settings, scope, known, readers=(), full=full)

    def sync(*, full=False):
        nonlocal cursor
        calls.clear()
        rows = []
        for batch in source(full).content(None if full else cursor):
            cursor = batch.cursor
            rows.extend(rows_to_json(batch.changes))
        return rows

    first, unsafe, failed, last = sync()
    assert [call[0] if isinstance(call, tuple) else call for call in calls] == expected
    for row in (first, last):
        assert row["sections"][0]["text"] != "\0"
        known[row["root_id"]] = row["source_revision"]
    for row in (unsafe, failed):
        assert row["sections"] == [{"text": "\0"}]
        assert row["source_revision"].startswith("invalid:")
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    [listing] = source().listing(None)
    assert listing.complete and set(listing.root_ids) == known.keys() | {
        unsafe["root_id"],
        failed["root_id"],
    }
    assert sync() == [unsafe, failed]
    assert len(calls) == len(expected) - 2
    recover()
    again, restored = sync()
    assert again == unsafe and restored["root_id"] == failed["root_id"]
    assert restored["sections"][0]["text"] != "\0"
    assert len(calls) == len(expected) - 2
    # A full read can fail under exactly the stamp already in the index.
    known[restored["root_id"]] = restored["source_revision"]
    deny()
    assert sync(full=True) == [unsafe, failed]
    assert sync() == [unsafe, failed]
    assert len(calls) == len(expected) - 2
    recover()
    assert sync() == [unsafe] and len(calls) == len(expected) - 2
    assert sync() == [unsafe] and len(calls) == len(expected) - 3


def check_blank_retry(source, known, blank, lock, replace):
    for batch in source().content(None):
        known.update((r["root_id"], r["source_revision"]) for r in batch.changes.to_pylist())
    assert len(known) == 2

    def confirm(cursor, second, *, full=False):
        blank()
        reader = source(full=full)
        documents = reader.documents

        def walks():
            yield from documents()
            second()

        reader.documents = walks
        for batch in reader.content(cursor):
            assert not batch.changes.num_rows
            cursor = batch.cursor
        return cursor

    pending = confirm(None, lock, full=True)
    cursor = confirm(pending, lock)
    blank()
    [removed] = [r for b in source().content(cursor) for r in b.changes.to_pylist()]
    assert removed["op"] == "delete" and removed["root_id"] in known

    # A replacement first seen during confirmation belongs to the next content walk.
    cursor = confirm(pending, replace)
    batches = list(source().content(cursor))
    [updated] = [r for b in batches for r in b.changes.to_pylist()]
    root = updated["root_id"]
    assert updated["op"] == "upsert" and root == removed["root_id"]
    assert set(updated["sections"][0]["text"].rsplit("\n\n", 1)[-1]) == {"y"}
    assert updated["source_revision"].partition(":")[2] == known[root].partition(":")[2]
    known[root] = updated["source_revision"]
    assert not any(b.changes.num_rows for b in source().content(batches[-1].cursor))
