"""The example provider, checked with the SDK's provider test kit."""

import json
import os
import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from fyrr_connectors import Limits, SourceContext, testkit

from fyrr_provider_markdown.connector import MarkdownConnector, Scope, Settings

DATA = Path(__file__).parent / "data"
GOLDEN = Path(__file__).parent / "golden"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """The test files with fixed modification times, so output is stable."""
    target = tmp_path / "docs"
    shutil.copytree(DATA, target)
    for index, path in enumerate(sorted(target.rglob("*.md"))):
        stamp = 1_759_225_000 + index * 60
        os.utime(path, (stamp, stamp))
    return target


def _stable(result: testkit.SyncResult, root: Path) -> list[dict]:
    """Replace the temporary path in URIs so the golden file is portable."""
    text = json.dumps(result.documents)
    return json.loads(text.replace(root.resolve().as_uri(), "file:///docs"))


def test_metadata_matches_the_published_schema() -> None:
    info = testkit.check_provider("markdown-dir")
    assert info["sync_kinds"] == ["content", "reconcile"]
    assert info["connection_types"] == ["fixed"]


def test_content_matches_the_golden_output(root: Path) -> None:
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(root)})
    result.documents = _stable(result, root)
    testkit.assert_golden(result, GOLDEN / "content.json")
    assert sum(batch.num_rows for batch in result.record_batches) == 2


def test_content_resumes_after_its_cursor(root: Path) -> None:
    first = testkit.run_sync(
        "markdown-dir", "content", scope={"root": str(root)}, settings={"batch_size": 1}
    )
    assert len(first.documents) == 2
    resumed = testkit.run_sync(
        "markdown-dir",
        "content",
        scope={"root": str(root)},
        cursor=first.documents[0]["cursor"]["end"],
    )
    assert [change["root_id"] for change in resumed.documents[0]["body"]["changes"]] == [
        first.documents[1]["body"]["changes"][0]["root_id"]
    ]


def test_a_file_that_keeps_an_older_time_is_sent(root: Path, monkeypatch) -> None:
    first = testkit.run_sync("markdown-dir", "content", scope={"root": str(root)})
    cursor = first.documents[-1]["cursor"]["end"]
    changes = first.documents[0]["body"]["changes"]
    known = {change["root_id"]: change["source_revision"] for change in changes}
    context = SourceContext(
        source_id="docs",
        permissions="fixed",
        readers=("grp:testkit",),
        settings=Settings(batch_size=1),
        scope=Scope(root=str(root)),
        limits=testkit.DEFAULT_LIMITS,
        lookup_revisions=lambda roots: {key: known[key] for key in roots if key in known},
    )
    connector = MarkdownConnector(context)

    def sent() -> list[tuple[str, str, str]]:
        return [
            (row["op"], row["root_id"], batch.cursor)
            for batch in connector.content(cursor)
            for row in batch.changes.select(["op", "root_id"]).to_pylist()
        ]

    assert sent() == []
    # A directory is renamed, and an earlier version of a file is put back with its time.
    (root / "guides").rename(root / "manuals")
    restored = root / "onboarding.md"
    restored.write_text("An earlier version.\n", encoding="utf-8")
    os.utime(restored, (1_759_000_000, 1_759_000_000))
    assert sent() == [
        ("upsert", "onboarding.md", cursor),
        ("upsert", "manuals/restore.md", cursor),
    ]
    # Without the lookup of revisions no file before the cursor is read.
    without = MarkdownConnector(replace(context, lookup_revisions=None))
    monkeypatch.setattr(without, "_document", None)
    assert list(without.content(cursor)) == []
    # A file that is renamed after it was listed does not stop the others.
    listed = connector._files()
    with monkeypatch.context() as patch:
        patch.setattr(connector, "_files", lambda: listed)
        restored.rename(root / "renamed.md")
        assert sent() == [("upsert", "manuals/restore.md", cursor)]
        # Nor does a directory in the place of a file, or a file in that of a directory.
        restored.mkdir()
        (root / "manuals").rename(root / "moved")
        (root / "manuals").touch()
        assert sent() == []
    restored.rmdir()
    (root / "manuals").unlink()
    (root / "moved").rename(root / "manuals")
    (root / "renamed.md").rename(restored)
    # Without text there is something to delete only if fyrr has the document.
    for path in (restored, root / "manuals" / "restore.md"):
        path.write_text("", encoding="utf-8")
        os.utime(path, (1_759_000_000, 1_759_000_000))
    assert sent() == [("delete", "onboarding.md", cursor)]


def _changes(result: testkit.SyncResult) -> list[tuple[str, str, list[str]]]:
    return [
        (change["op"], change["root_id"], [section["text"] for section in change["sections"]])
        for document in result.documents
        for change in document["body"]["changes"]
    ]


def test_a_document_without_text_is_deleted(root: Path) -> None:
    first = testkit.run_sync("markdown-dir", "content", scope={"root": str(root)})
    cursor = first.documents[-1]["cursor"]["end"]
    restore = root / "guides" / "restore.md"

    for emptied in ("# Restoring a namespace\n\n## Checks  \n", ""):
        restore.write_text(emptied, encoding="utf-8")
        stamp = 1_759_300_000 + len(emptied)
        os.utime(restore, (stamp, stamp))
        changed = testkit.run_sync(
            "markdown-dir", "content", scope={"root": str(root)}, cursor=cursor
        )
        assert _changes(changed) == [("delete", "guides/restore.md", [])]
        # A replay from the start sends the same delete again.
        assert ("delete", "guides/restore.md", []) in _changes(
            testkit.run_sync("markdown-dir", "content", scope={"root": str(root)})
        )

    restore.write_text("# Réstore\n\nRun the job, then verify ✓.\n", encoding="utf-8")
    os.utime(restore, (1_759_400_000, 1_759_400_000))
    restored = testkit.run_sync("markdown-dir", "content", scope={"root": str(root)}, cursor=cursor)
    assert _changes(restored) == [("upsert", "guides/restore.md", ["Run the job, then verify ✓."])]


def test_a_path_that_is_no_root_id_is_skipped(tmp_path: Path) -> None:
    valid = tmp_path / "ž.db.md"
    valid.write_text("# Ž\n\nfirst\n", encoding="utf-8")
    os.utime(valid, (1_759_225_000, 1_759_225_000))
    first = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    cursor = first.documents[-1]["cursor"]["end"]

    # A leading no-break space is surrounding whitespace, which no root ID has.
    for index, body in enumerate(("# Žirafa\n", "# Žirafa\n\nbody\n")):
        invalid = tmp_path / "\u00a0ž.md"
        invalid.write_text(body, encoding="utf-8")
        os.utime(invalid, (1_759_225_060 + index, 1_759_225_060 + index))
        valid.write_text(f"# Ž\n\nsecond {index}\n", encoding="utf-8")
        os.utime(valid, (1_759_225_120 + index, 1_759_225_120 + index))
        changed = testkit.run_sync(
            "markdown-dir", "content", scope={"root": str(tmp_path)}, cursor=cursor
        )
        assert _changes(changed) == [("upsert", "ž.db.md", [f"second {index}"])]
        assert changed.documents[-1]["cursor"]["end"] == f"{1_759_225_120 + index}000000000:ž.db.md"

    listing = testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(tmp_path)})
    assert listing.documents[0]["body"]["root_ids"] == ["ž.db.md"]


def test_a_path_that_is_not_utf8_is_skipped(tmp_path: Path) -> None:
    valid = tmp_path / "valid.md"
    valid.write_text("# Valid\n\nfirst\n", encoding="utf-8")
    os.utime(valid, (1_759_225_000, 1_759_225_000))
    first = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    cursor = first.documents[-1]["cursor"]["end"]

    # A file name that is not UTF-8 decodes to a surrogate, which no root ID holds.
    invalid = os.path.join(os.fsencode(tmp_path), b"\xff.md")
    with open(invalid, "wb") as file:
        file.write(b"# Old\n\nbody\n")
    os.utime(invalid, (1_759_224_000, 1_759_224_000))
    valid.write_text("# Valid\n\nsecond\n", encoding="utf-8")
    os.utime(valid, (1_759_225_060, 1_759_225_060))
    changed = testkit.run_sync(
        "markdown-dir", "content", scope={"root": str(tmp_path)}, cursor=cursor
    )
    assert _changes(changed) == [("upsert", "valid.md", ["second"])]

    listing = testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(tmp_path)})
    assert listing.documents[0]["body"]["root_ids"] == ["valid.md"]


def test_listing_is_complete(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result = testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(root)})
    body = result.documents[0]["body"]
    assert body["root_ids"] == ["guides/restore.md", "onboarding.md"]
    assert body["last"] and body["complete"]

    empty = root / "empty"
    empty.mkdir()
    result = testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(empty)})
    assert result.documents[0]["body"]["complete"]
    assert result.documents[0]["body"]["root_ids"] == []
    for unavailable in (root / "missing", root / "onboarding.md"):
        with pytest.raises(ValueError, match="source_unavailable"):
            testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(unavailable)})

    linked = root / "linked"
    linked.symlink_to(root / "guides", target_is_directory=True)
    try:
        with pytest.raises(ValueError, match="source_unavailable"):
            testkit.run_sync(
                "markdown-dir", "reconcile", scope={"root": str(root), "pattern": "linked/*.md"}
            )
    finally:
        linked.unlink()

    scandir = os.scandir

    def denied(path):
        if Path(path) == root / "guides":
            raise PermissionError("unavailable fixture directory")
        return scandir(path)

    monkeypatch.setattr(os, "scandir", denied)
    with pytest.raises(ValueError, match="source_unavailable"):
        testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(root)})


def _files(root: Path, names: list[str], text: str = "body") -> None:
    """One Markdown file per relative name, with modification times in name order."""
    for index, name in enumerate(names):
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"# {index}\n\n{text} {index}\n", encoding="utf-8")
        os.utime(path, (1_759_225_000 + index, 1_759_225_000 + index))


def _roots(result: testkit.SyncResult) -> list[str]:
    return [change["root_id"] for doc in result.documents for change in doc["body"]["changes"]]


def test_content_batches_stay_within_the_writer_limits(tmp_path: Path) -> None:
    names = [f"doc-{index:03}.md" for index in range(257)]
    _files(tmp_path, names)
    scope = {"root": str(tmp_path)}
    # A batch size above the writer's 256 rows is cut at 256.
    result = testkit.run_sync("markdown-dir", "content", scope=scope, settings={"batch_size": 1000})
    assert [batch.num_rows for batch in result.record_batches] == [256, 1]
    assert _roots(result) == names
    cursors = [doc["cursor"]["end"] for doc in result.documents]
    assert cursors == ["1759225255000000000:doc-255.md", "1759225256000000000:doc-256.md"]
    resumed = testkit.run_sync("markdown-dir", "content", scope=scope, cursor=cursors[0])
    assert _roots(resumed) == ["doc-256.md"]


def test_content_batches_stay_within_the_byte_limit(tmp_path: Path) -> None:
    # Root IDs near the 512-byte limit, of two-byte characters, and multibyte text.
    long = "ž" * 120
    names = [f"{long}/{long}/ž{index:02}.md" for index in range(20)]
    assert max(len(name.encode()) for name in names) > 480
    _files(tmp_path, names, text="Žluťoučký kůň ✓ " * 50)
    limits = Limits(max_rows=256, max_bytes=16 << 10, document_max_bytes=8 << 20)
    result = testkit.run_sync(
        "markdown-dir", "content", scope={"root": str(tmp_path)}, limits=limits
    )
    # The test kit checks every batch against `limits`.
    assert len(result.record_batches) > 2
    assert _roots(result) == names


def test_a_document_over_a_batch_alone_is_quarantined(tmp_path: Path) -> None:
    # Many short sections: the file is under a batch's bytes, its row is over them.
    rich = "".join(f"## Heading {index}\n\nline {index}\n\n" for index in range(500))
    limits = Limits(max_rows=256, max_bytes=16 << 10, document_max_bytes=8 << 20)
    assert len(rich.encode()) < limits.max_bytes
    _files(tmp_path, ["before.md", "rich.md", "after.md"])
    rich_file = tmp_path / "rich.md"
    stamp = rich_file.stat().st_mtime_ns
    rich_file.write_text(rich, encoding="utf-8")
    os.utime(rich_file, ns=(stamp, stamp))
    scope = {"root": str(tmp_path)}
    result = testkit.run_sync("markdown-dir", "content", scope=scope, limits=limits)
    # The test kit checks every batch against `limits`. The others keep their text
    # and their order; the cursor ends after the last.
    assert _changes(result) == [
        ("upsert", "before.md", ["body 0"]),
        ("upsert", "rich.md", ["\0"]),
        ("upsert", "after.md", ["body 2"]),
    ]
    end = result.documents[-1]["cursor"]["end"]
    assert end == "1759225002000000000:after.md"

    # A smaller edit sends the document again, with its text.
    rich_file.write_text("## Heading\n\nline\n", encoding="utf-8")
    os.utime(rich_file, (1_759_226_000, 1_759_226_000))
    edited = testkit.run_sync("markdown-dir", "content", scope=scope, cursor=end, limits=limits)
    assert _changes(edited) == [("upsert", "rich.md", ["line"])]


def test_front_matter_over_the_metadata_limits_is_cut_to_them(tmp_path: Path) -> None:
    # A value over 1,024 bytes, more than 32 labels, a control character and a
    # heading over 1,024 bytes: each alone failed the read on every run.
    _files(tmp_path, ["before.md", "wide.md", "after.md"])
    wide = tmp_path / "wide.md"
    stamp = wide.stat().st_mtime_ns
    labels = ", ".join(f"label-{index}" for index in range(40))
    wide.write_text(
        f"---\ntitle: x{'ž' * 512}\nauthor: Ada\tLovelace\nlabels: {labels}\n---\n"
        f"# {'h' * 1025}\n\nline\n",
        encoding="utf-8",
    )
    os.utime(wide, ns=(stamp, stamp))
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    assert _changes(result) == [
        ("upsert", "before.md", ["body 0"]),
        ("upsert", "wide.md", ["line"]),
        ("upsert", "after.md", ["body 2"]),
    ]
    change = result.documents[0]["body"]["changes"][1]
    # Cut inside a two-byte character, which is dropped.
    assert change["metadata"]["title"] == "x" + "ž" * 511
    assert change["metadata"]["author"] == "Ada Lovelace"
    assert change["metadata"]["labels"] == [f"label-{index}" for index in range(32)]
    assert change["sections"][0]["location"]["label"] == "h" * 1024


def _write(path: Path, text: str, stamp: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="")
    os.utime(path, (stamp, stamp))


def test_values_derived_from_the_path_stay_within_the_contract(tmp_path: Path) -> None:
    # Without a title or heading the title is the file's stem, then its root ID.
    # A directory that ends in whitespace, or one too long for an attribute, has
    # no `markdown.directory` attribute: a cut value would name another directory.
    deep = "d" * 250 + "/" + "d" * 250
    for index, name in enumerate(["notes .md", "dir/ .md", "foo /a.md", f"{deep}/b.md", "c.md"]):
        _write(tmp_path / name, "plain text\n", 1_759_225_000 + index)
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    changes = [change for doc in result.documents for change in doc["body"]["changes"]]
    assert [
        (change["root_id"], change["metadata"]["title"], change["attributes"]) for change in changes
    ] == [
        ("notes .md", "notes", ["markdown.directory=."]),
        ("dir/ .md", "dir/ .md", ["markdown.directory=dir"]),
        ("foo /a.md", "a", []),
        (f"{deep}/b.md", "b", []),
        ("c.md", "c", ["markdown.directory=."]),
    ]


def test_only_markdown_line_endings_split_lines(tmp_path: Path) -> None:
    # Other separators of `str.splitlines` stay in their line, as spaces where
    # a metadata value cannot hold them.
    _write(
        tmp_path / "a.md",
        "---\nlabels: red\x0bblue, green\n---\n# One\x85Two\rtext\r\n",
        1_759_225_000,
    )
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    (change,) = result.documents[0]["body"]["changes"]
    assert change["metadata"]["labels"] == ["red blue", "green"]
    assert change["sections"] == [
        {"text": "text", "location": {"kind": "heading", "label": "One Two"}}
    ]


def test_a_modification_time_no_datetime_holds_leaves_out_updated_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A file dated before year 1 refused the whole read with "year 0 is out of
    # range" (on tmpfs), so the files after it never synced. Not every filesystem
    # keeps such a time, so the conversion fails here for any time before 1970.
    from datetime import datetime

    from fyrr_provider_markdown import connector

    class Bounded(datetime):
        @classmethod
        def fromtimestamp(cls, stamp, tz=None):  # type: ignore[override]
            if stamp < 0:
                raise ValueError("year 0 is out of range")
            return datetime.fromtimestamp(stamp, tz)

    monkeypatch.setattr(connector, "datetime", Bounded)
    _write(tmp_path / "old.md", "# Old\n\ntext\n", -1_000)
    _write(tmp_path / "new.md", "# New\n\ntext\n", 1_759_225_000)
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(tmp_path)})
    changes = [change for doc in result.documents for change in doc["body"]["changes"]]
    assert [change["root_id"] for change in changes] == ["old.md", "new.md"]
    assert changes[0]["metadata"].get("updated_at") is None
    assert changes[1]["metadata"]["updated_at"] == "2025-09-30T09:36:40Z"


def test_a_document_whose_uri_is_over_the_limit_is_quarantined(tmp_path: Path) -> None:
    # Each "ž" is six bytes of the file URI: this root alone is over its 4,096.
    root = tmp_path.joinpath(*["ž" * 120] * 6)
    _write(root / "a.md", "# A\n\ntext a\n", 1_759_225_000)
    _write(root / "x.md", "# X\n\ntext x\n", 1_759_225_001)
    assert len((root / "x.md").resolve().as_uri().encode()) > 4096
    result = testkit.run_sync("markdown-dir", "content", scope={"root": str(root)})
    assert _changes(result) == [("upsert", "a.md", ["\0"]), ("upsert", "x.md", ["\0"])]
    change = result.documents[0]["body"]["changes"][1]
    assert change["metadata"]["source_uri"] == "markdown-dir:x.md"


def test_a_quarantined_document_and_its_neighbor_are_weighed_as_one_batch(
    tmp_path: Path,
) -> None:
    # The marker's one section has no location and every section of the neighbor
    # has one: a batch of both needs validity bitmaps that neither row has alone.
    def headings(count: int) -> str:
        return "".join(f"## Heading {index}\n\nline {index}\n\n" for index in range(count))

    _files(tmp_path, ["a-rich.md", "b-neighbor.md", "c-after.md"])
    for name, count in (("a-rich.md", 20_000), ("b-neighbor.md", 3_000)):
        path = tmp_path / name
        stamp = path.stat().st_mtime_ns
        path.write_text(headings(count), encoding="utf-8")
        os.utime(path, ns=(stamp, stamp))
    scope = {"root": str(tmp_path)}
    alone = testkit.run_sync(
        "markdown-dir",
        "content",
        scope=scope,
        settings={"batch_size": 1},
        limits=Limits(max_rows=256, max_bytes=400 << 10, document_max_bytes=8 << 20),
    )
    assert _changes(alone)[0] == ("upsert", "a-rich.md", ["\0"])
    marker, neighbor, _ = (batch.get_total_buffer_size() for batch in alone.record_batches)
    # At a limit of exactly their two rows the test kit, which checks every batch
    # against `limits`, sees whether they were joined.
    limits = Limits(max_rows=256, max_bytes=marker + neighbor, document_max_bytes=8 << 20)
    result = testkit.run_sync("markdown-dir", "content", scope=scope, limits=limits)
    assert [root for _, root, _ in _changes(result)] == ["a-rich.md", "b-neighbor.md", "c-after.md"]


def _parts(result: testkit.SyncResult) -> list[dict]:
    return [doc["body"] for doc in result.documents]


def test_listing_parts_stay_within_the_writer_limits(tmp_path: Path) -> None:
    names = [f"d{index // 1000:02}/doc-{index:05}.md" for index in range(16_385)]
    for name in names:
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"# x\n\ny\n")
    result = testkit.run_sync("markdown-dir", "reconcile", scope={"root": str(tmp_path)})
    parts = _parts(result)
    assert len(parts) == 65
    assert [part["part"] for part in parts] == list(range(65))
    assert len({part["listing_id"] for part in parts}) == 1
    assert [(part["last"], part["complete"]) for part in parts] == [(False, False)] * 64 + [
        (True, True)
    ]
    assert [root for part in parts for root in part["root_ids"]] == sorted(names)

    # A listing read again from a part's cursor is a new whole listing.
    again = _parts(
        testkit.run_sync(
            "markdown-dir",
            "reconcile",
            scope={"root": str(tmp_path)},
            cursor=result.documents[0]["cursor"]["end"],
        )
    )
    assert [part["part"] for part in again] == list(range(65))
    assert again[0]["listing_id"] != parts[0]["listing_id"]
    assert [root for part in again for root in part["root_ids"]] == sorted(names)


def test_listing_parts_stay_within_the_byte_limit(tmp_path: Path) -> None:
    long = "ž" * 120
    names = [f"{long}/{long}/ž{index:02}.md" for index in range(20)]
    _files(tmp_path, names)
    limits = Limits(max_rows=256, max_bytes=4 << 10, document_max_bytes=8 << 20)
    result = testkit.run_sync(
        "markdown-dir", "reconcile", scope={"root": str(tmp_path)}, limits=limits
    )
    parts = _parts(result)
    assert len(parts) > 2
    assert [root for part in parts for root in part["root_ids"]] == sorted(names)
    assert [part["complete"] for part in parts] == [False] * (len(parts) - 1) + [True]


def test_invalid_scope_is_refused(root: Path) -> None:
    with pytest.raises(AssertionError, match="scope does not match"):
        testkit.run_sync("markdown-dir", "content", scope={"directory": "/srv"})

    for pattern in ("", "/absolute/*.md", "../*.md", "**/../*.md", "**/", "*.md\0"):
        with pytest.raises(ValueError, match="scope_pattern_invalid"):
            testkit.run_sync(
                "markdown-dir", "reconcile", scope={"root": str(root), "pattern": pattern}
            )
