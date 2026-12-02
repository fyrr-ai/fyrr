"""The example provider, checked with the SDK's provider test kit."""

import json
import os
import shutil
from pathlib import Path

import pytest
from fyrr_connectors import testkit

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


def test_invalid_scope_is_refused(root: Path) -> None:
    with pytest.raises(AssertionError, match="scope does not match"):
        testkit.run_sync("markdown-dir", "content", scope={"directory": "/srv"})

    for pattern in ("", "/absolute/*.md", "../*.md", "**/../*.md", "**/", "*.md\0"):
        with pytest.raises(ValueError, match="scope_pattern_invalid"):
            testkit.run_sync(
                "markdown-dir", "reconcile", scope={"root": str(root), "pattern": pattern}
            )
