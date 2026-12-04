"""Arrow document-change batches match the published contract exactly."""

import json
import re
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest

from fyrr_connectors import (
    DOCUMENT_CHANGES_SCHEMA,
    ContractViolation,
    Delete,
    Location,
    Metadata,
    Section,
    Upsert,
    check_document_changes,
    document_changes,
)
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.testkit import published_document_changes_schema

REPO = Path(__file__).resolve().parents[2]
SENTINEL = "SENTINEL-py-7c3e"


def _from_fixture(change: dict) -> Upsert | Delete:
    common = {
        key: change[key]
        for key in ("source_revision", "revision_order", "expected_prior_revision")
        if key in change
    }
    if "permission_revision" in change:
        common["permission_revision"] = change["permission_revision"]
    if change["op"] == "delete":
        return Delete(root_id=change["root_id"], **common)
    meta = dict(change["metadata"])
    for key in ("created_at", "updated_at"):
        if key in meta:
            meta[key] = datetime.fromisoformat(meta[key])
    sections = [
        Section(
            text=section["text"],
            location=Location(**section["location"]) if "location" in section else None,
            readers=section.get("readers"),
            vector=section.get("vector"),
        )
        for section in change["sections"]
    ]
    return Upsert(
        root_id=change["root_id"],
        readers=change["readers"],
        containers=change["containers"],
        attributes=change["attributes"],
        metadata=Metadata(**meta),
        sections=sections,
        **common,
    )


def test_schema_equals_the_published_contract() -> None:
    published = published_document_changes_schema()
    assert DOCUMENT_CHANGES_SCHEMA.equals(published, check_metadata=True)


def test_golden_fixture_round_trips_through_arrow() -> None:
    fixture = json.loads(
        (REPO / "fixtures/contracts/connector-batch/document-changes.json").read_text()
    )
    changes = fixture["body"]["changes"]
    batch = document_changes(_from_fixture(change) for change in changes)
    assert batch.schema.equals(DOCUMENT_CHANGES_SCHEMA, check_metadata=True)
    assert rows_to_json(batch) == changes


def test_pyarrow_defaults_are_refused_with_the_differences() -> None:
    rows = [{"op": "delete", "root_id": "a", "readers": [], "sections": []}]
    with pytest.raises(ContractViolation) as caught:
        check_document_changes(pa.RecordBatch.from_pylist(rows))
    message = str(caught.value)
    assert "field op must have nullable=False" in message
    assert "missing field labels" in message
    assert "schema metadata fyrr.contract" in message
    large = DOCUMENT_CHANGES_SCHEMA.set(1, pa.field("root_id", pa.large_string(), nullable=False))
    with pytest.raises(ContractViolation, match="root_id has type large_string"):
        check_document_changes(pa.RecordBatch.from_pylist([], schema=large))


def test_nulls_in_non_nullable_fields_are_refused_at_any_depth() -> None:
    base = document_changes(
        [
            Upsert(
                root_id="a",
                source_revision="1",
                metadata=Metadata(source_uri="x://a", source_type="t"),
                sections=[Section(text="t")],
            )
        ]
    ).to_pylist()
    for mutate, field in [
        (lambda row: row.update(readers=None), "readers"),
        (lambda row: row.update(labels=[None]), "labels[]"),
        (lambda row: row["sections"][0].update(text=None), "sections[].text"),
    ]:
        rows = json.loads(json.dumps(base))
        mutate(rows[0])
        batch = pa.RecordBatch.from_pylist(rows, schema=DOCUMENT_CHANGES_SCHEMA)
        with pytest.raises(ContractViolation, match=f"field {re.escape(field)} is not nullable"):
            check_document_changes(batch)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"sections": []}, "at least one section"),
        ({"readers": [f"bad:{SENTINEL}"]}, "usr:<id> or grp:<id>"),
        ({"attributes": [SENTINEL]}, "key=value"),
        ({"root_id": f" {SENTINEL}"}, "surrounding whitespace"),
        (
            {"metadata": Metadata(source_uri="u", source_type="t", title=SENTINEL * 200)},
            "metadata.title exceeds",
        ),
        (
            {
                "metadata": Metadata(
                    source_uri="u", source_type="t", created_at=datetime(2026, 1, 1)
                )
            },
            "timezone-aware",
        ),
    ],
    ids=["empty-sections", "readers", "attributes", "root-id", "title", "timestamp"],
)
def test_semantic_violations_are_refused_without_values(change, message: str) -> None:
    valid = {
        "root_id": "a",
        "source_revision": "1",
        "metadata": Metadata(source_uri="u", source_type="t"),
        "sections": [Section(text="x")],
    }
    with pytest.raises(ContractViolation) as caught:
        document_changes([Upsert(**(valid | change))])
    assert message in str(caught.value)
    assert SENTINEL not in str(caught.value)


def test_a_document_appears_once_per_batch() -> None:
    with pytest.raises(ContractViolation, match="appears twice"):
        document_changes([Delete(root_id="a"), Delete(root_id="a")])


def _golden_changes() -> list[Upsert | Delete]:
    document = json.loads(
        (REPO / "fixtures/contracts/connector-batch/document-changes.json").read_text()
    )
    return [_from_fixture(change) for change in document["body"]["changes"]]


def _counting(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """Counts the rows `document_changes` builds and the rows it checks."""
    from fyrr_connectors import arrow

    counts = {"built": 0, "checked": 0}
    build, check = arrow._row, arrow.check_document_changes_json

    def built(change):
        counts["built"] += 1
        return build(change)

    def checked(rows):
        counts["checked"] += len(rows)
        return check(rows)

    monkeypatch.setattr(arrow, "_row", built)
    monkeypatch.setattr(arrow, "check_document_changes_json", checked)
    return counts


def test_a_batcher_builds_and_checks_each_change_once(monkeypatch: pytest.MonkeyPatch) -> None:
    from fyrr_connectors import ContentBatcher, Limits

    changes = _golden_changes()
    expected = rows_to_json(document_changes(changes))
    counts = _counting(monkeypatch)
    batcher = ContentBatcher(Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=1 << 16))
    for change in changes:
        encoded = batcher.encode(change)
        assert batcher.fits(encoded)
        batcher.add(encoded)
    taken, rows = batcher.take()
    assert counts == {"built": len(changes), "checked": len(changes)}
    assert taken == changes and not batcher
    assert rows.schema.equals(DOCUMENT_CHANGES_SCHEMA, check_metadata=True)
    assert rows_to_json(rows) == expected


def test_a_batcher_keeps_rows_and_bytes() -> None:
    from fyrr_connectors import ContentBatcher, Limits

    def upsert(root: str, text: str) -> Upsert:
        return Upsert(
            root_id=root,
            source_revision=text[:8],
            metadata=Metadata(source_uri=f"file:///{root}", source_type="test"),
            sections=[Section(text=text)],
        )

    one = ContentBatcher.encode(upsert("a", "x" * 1000))
    limits = Limits(max_rows=3, max_bytes=one.weight * 2 + 10, document_max_bytes=1 << 20)
    batcher = ContentBatcher(limits)
    for root in "ab":
        batcher.add(ContentBatcher.encode(upsert(root, "x" * 1000)))
    third = ContentBatcher.encode(upsert("c", "z" * 1000))
    assert not batcher.fits(third)
    # A later change of a pending root replaces it in its place.
    again = ContentBatcher.encode(upsert("a", "y" * 1000))
    assert batcher.fits(again)
    batcher.add(again)
    assert len(batcher) == 2
    changes, rows = batcher.take()
    assert [change.root_id for change in changes] == ["a", "b"]
    assert rows.column("source_revision").to_pylist() == ["y" * 8, "x" * 8]
    assert rows.get_total_buffer_size() <= limits.max_bytes
    batcher.add(third)
    big = ContentBatcher.encode(upsert("d", "w" * limits.max_bytes))
    assert batcher.oversized(big)
    with pytest.raises(ContractViolation, match=r"exceeds limits\.max_bytes alone"):
        batcher.add(big)
    small = ContentBatcher(Limits(max_rows=1, max_bytes=1 << 20, document_max_bytes=1 << 20))
    small.add(third)
    assert small.full
    # A full batcher has no row for another root, but a change of its root
    # replaces the pending one; a replacement over the bytes does not fit.
    assert not small.fits(one)
    assert small.fits(ContentBatcher.encode(upsert("c", "v" * 1000)))
    tight = ContentBatcher(limits)
    for root in "ab":
        tight.add(ContentBatcher.encode(upsert(root, "x" * 1000)))
    assert not tight.fits(ContentBatcher.encode(upsert("a", "u" * 3000)))


def test_a_batcher_hands_over_a_roots_latest_change_once() -> None:
    """An upsert and a later delete of one root: the batch holds the delete,
    in the upsert's place, and one row for the root."""
    from fyrr_connectors import ContentBatcher, Limits

    batcher = ContentBatcher(Limits(max_rows=8, max_bytes=1 << 20, document_max_bytes=1 << 16))
    first = Upsert(
        root_id="a",
        source_revision="1",
        metadata=Metadata(source_uri="file:///a", source_type="test"),
        sections=[Section(text="Old.")],
    )
    for change in (first, replace(first, root_id="b"), Delete(root_id="a", source_revision="gone")):
        encoded = batcher.encode(change)
        assert batcher.fits(encoded)
        batcher.add(encoded)
    changes, rows = batcher.take()
    assert [(change.root_id, type(change).__name__) for change in changes] == [
        ("a", "Delete"),
        ("b", "Upsert"),
    ]
    assert rows.num_rows == 2


def test_text_checks_refuse_exactly_the_control_characters() -> None:
    import sys
    import unicodedata

    from fyrr_connectors.validate import check_attributes, check_text

    for code in range(sys.maxunicode + 1):
        if 0xD800 <= code <= 0xDFFF:
            continue
        character = chr(code)
        control = unicodedata.category(character) == "Cc"
        try:
            check_text("field", f"a{character}b", 64)
        except ContractViolation as violation:
            assert control or str(violation) != "field contains control characters", hex(code)
        else:
            assert not control, hex(code)
    for code in range(0x300):
        if chr(code) == "=":
            continue  # the separator: `k==v` is the key `k`
        key = f"k{chr(code)}"
        allowed = chr(code) in "abcdefghijklmnopqrstuvwxyz0123456789._-"
        try:
            check_attributes([f"{key}=v"])
        except ContractViolation:
            assert not allowed, hex(code)
        else:
            assert allowed, hex(code)


def _pack(batcher, changes):
    """The batches of `changes` packed as the batcher's documented loop does."""
    out = []
    for change in changes:
        encoded = batcher.encode(change)
        if not batcher.fits(encoded):
            out.append(batcher.take()[0])
        batcher.add(encoded)
        if batcher.full:
            out.append(batcher.take()[0])
    if batcher:
        out.append(batcher.take()[0])
    return [[(change.root_id, type(change).__name__) for change in batch] for batch in out]


def _document(root: str, revision: str, text: str = "Body.") -> Upsert:
    return Upsert(
        root_id=root,
        source_revision=revision,
        metadata=Metadata(source_uri=f"file:///{root}", source_type="test"),
        sections=[Section(text=text)],
    )


def test_every_change_of_a_repeated_root_reaches_fyrr_in_its_order() -> None:
    from dataclasses import replace

    from fyrr_connectors import ContentBatcher, Limits

    def pack(changes, max_bytes):
        limits = Limits(max_rows=256, max_bytes=max_bytes, document_max_bytes=1 << 20)
        return _pack(ContentBatcher(limits), changes)

    # A delete of `a`, another root, then `a` again, none ordered: the later
    # change of `a` replaces the delete in its place; `a` alone is too large to
    # join `b`, so `b` goes first.
    a = _document("a", "v2", "x" * 1000)
    exact = ContentBatcher.encode(a).rows.get_total_buffer_size()
    assert pack([Delete(root_id="a"), _document("b", "v1"), a], 1 << 20) == [
        [("a", "Upsert"), ("b", "Upsert")],
    ]
    assert pack([Delete(root_id="a"), _document("b", "v1"), a], exact) == [
        [("a", "Delete"), ("b", "Upsert")],
        [("a", "Upsert")],
    ]
    # A newer upsert then a stale delete: both reach fyrr, which orders them.
    newer = replace(_document("a", "v2"), revision_order=2)
    stale = Delete(root_id="a", source_revision="v1", revision_order=1)
    assert pack([newer, stale], 1 << 20) == [[("a", "Upsert")], [("a", "Delete")]]
    # A conditional delete follows the upsert that makes its expected revision.
    conditional = Delete(root_id="a", expected_prior_revision="v2")
    assert pack([_document("a", "v2"), conditional], 1 << 20) == [
        [("a", "Upsert")],
        [("a", "Delete")],
    ]


def test_a_join_that_is_not_one_batch_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    from fyrr_connectors import arrow

    row = document_changes([_document("a", "v2")])

    class SplitTable:
        @staticmethod
        def from_batches(batches, schema):
            return SplitTable()

        def combine_chunks(self):
            return self

        def to_batches(self):
            return [row, row]

    monkeypatch.setattr(arrow.pa, "Table", SplitTable)
    with pytest.raises(ContractViolation, match="not one batch"):
        arrow.join_document_changes([row])


def test_a_root_is_held_once_by_the_id_its_row_holds() -> None:
    from fyrr_connectors import ContentBatcher, Limits

    # `b"a"` and `"a"` both become the row's root ID `a`.
    batcher = ContentBatcher(Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=1 << 20))
    first, second = Delete(root_id="a"), Delete(root_id=b"a")  # type: ignore[arg-type]
    assert _pack(batcher, [first, second]) == [[(b"a", "Delete")]]
