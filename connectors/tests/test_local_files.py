"""Local files whose configured roots change between syncs."""

from pathlib import Path

from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.config import NoConfig
from fyrr_connectors.connector import Limits, SourceContext
from fyrr_connectors.local_files import LocalFiles, LocalFilesScope

LIMITS = Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=1 << 16)


class Writer:
    """The revision view of a writer: published revisions, then pending changes."""

    def __init__(self) -> None:
        self.published: dict[str, tuple[str, str]] = {}
        self.pending: dict[str, tuple[str, str] | None] = {}

    def view(self) -> dict[str, str]:
        merged = {**self.published, **self.pending}
        return {root: value[0] for root, value in merged.items() if value is not None}

    def sync(self, paths: list[Path]) -> list[dict]:
        """One content sync; the changes it emitted."""
        view = self.view()
        pages = iter([list(view.items())])
        connector = LocalFiles(
            SourceContext(
                source_id="files",
                permissions="fixed",
                readers=("grp:a",),
                settings=NoConfig(),
                scope=LocalFilesScope.parse({"paths": [str(path) for path in paths]}),
                limits=LIMITS,
                lookup_revisions=lambda roots: {r: view[r] for r in roots if r in view},
                next_revisions=lambda: next(pages, []),
            )
        )
        emitted = []
        for batch in connector.content(None):
            for change in rows_to_json(batch.changes):
                emitted.append(change)
                if change["op"] == "delete":
                    self.pending[change["root_id"]] = None
                else:
                    uri = change["metadata"]["source_uri"]
                    self.pending[change["root_id"]] = (change["source_revision"], uri)
        return emitted

    def commit(self) -> dict[str, str]:
        for root, value in self.pending.items():
            if value is None:
                self.published.pop(root, None)
            else:
                self.published[root] = value
        self.pending.clear()
        return {root: uri for root, (_, uri) in sorted(self.published.items())}


def test_roots_expand_reorder_and_contract(tmp_path: Path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    (a / "1").mkdir(parents=True)
    b.mkdir()
    # Equal relative names and bytes in both roots, and a numeric directory
    # whose flat ID reads like an indexed one.
    for root in (a, b):
        (root / "same.txt").write_text("same")
    (a / "1" / "deep.txt").write_text("deep")
    (b / "only-b.txt").write_text("b")

    def uri(path: Path) -> str:
        return path.absolute().as_uri()

    writer = Writer()
    writer.sync([a])
    assert writer.commit() == {"1/deep.txt": uri(a / "1/deep.txt"), "same.txt": uri(a / "same.txt")}
    writer.sync([a, b])
    expanded = {
        "0/1/deep.txt": uri(a / "1/deep.txt"),
        "0/same.txt": uri(a / "same.txt"),
        "1/only-b.txt": uri(b / "only-b.txt"),
        "1/same.txt": uri(b / "same.txt"),
    }
    assert writer.commit() == expanded
    # A reorder moves equal files under each other's IDs: their URIs follow,
    # and a retry before the commit changes nothing.
    assert writer.sync([b, a])
    assert writer.sync([b, a]) == [], "a retry emits nothing more"
    reordered = {
        "0/only-b.txt": uri(b / "only-b.txt"),
        "0/same.txt": uri(b / "same.txt"),
        "1/1/deep.txt": uri(a / "1/deep.txt"),
        "1/same.txt": uri(a / "same.txt"),
    }
    assert writer.commit() == reordered
    writer.sync([b, a])
    assert not writer.pending
    # A delete that is still pending when the roots contract.
    (b / "only-b.txt").unlink()
    writer.sync([b, a])
    assert writer.pending == {"0/only-b.txt": None}
    writer.sync([a])
    writer.sync([a])
    assert writer.commit() == {"1/deep.txt": uri(a / "1/deep.txt"), "same.txt": uri(a / "same.txt")}
    # Appending a root keeps the IDs of the roots before it.
    writer.sync([a, b])
    writer.commit()
    (tmp_path / "c").mkdir()
    writer.sync([a, b, tmp_path / "c"])
    assert writer.pending == {}


def test_an_entry_that_cannot_be_classified_fails_the_walk_and_deletes_nothing(
    tmp_path: Path, monkeypatch
) -> None:
    import errno
    import os

    import pytest

    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "kept.txt").write_text("kept")
    (root / "top.txt").write_text("top")
    writer = Writer()
    writer.sync([root])
    writer.commit()
    scandir = os.scandir

    class Failing:
        """A directory entry whose type cannot be read (EIO)."""

        def __init__(self, entry):
            self._entry, self.name, self.path = entry, entry.name, entry.path

        def is_symlink(self):
            return self._entry.is_symlink()

        def is_dir(self, **_):
            raise OSError(errno.EIO, "I/O error")

        def is_file(self, **_):
            raise OSError(errno.EIO, "I/O error")

        def stat(self, **_):
            raise OSError(errno.EIO, "I/O error")

    class Listing:
        def __init__(self, path):
            self._entries = scandir(path)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self._entries.close()

        def __iter__(self):
            return self

        def __next__(self):
            entry = next(self._entries)
            return Failing(entry) if entry.name == "sub" else entry

        def close(self):
            self._entries.close()

    monkeypatch.setattr(os, "scandir", Listing)
    with pytest.raises(ValueError, match="source_unavailable"):
        writer.sync([root])
    assert writer.pending == {}


def _after_first_listing(monkeypatch, change) -> None:
    """Run `change` once, right after the walk lists its first directory."""
    import os

    scandir, done = os.scandir, []

    class Listing:
        def __init__(self, path):
            self._entries = scandir(path)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self._entries.close()
            if not done:
                done.append(True)
                change()

        def __iter__(self):
            return self

        def __next__(self):
            return next(self._entries)

        def close(self):
            self._entries.close()

    monkeypatch.setattr(os, "scandir", Listing)


def test_a_directory_that_vanishes_before_its_walk_is_skipped(tmp_path, monkeypatch) -> None:
    import shutil

    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "gone.txt").write_text("gone")
    (root / "top.txt").write_text("top")
    writer = Writer()
    writer.sync([root])
    writer.commit()
    _after_first_listing(monkeypatch, lambda: shutil.rmtree(root / "sub"))
    writer.sync([root])
    assert writer.pending == {"sub/gone.txt": None}


def test_a_file_that_vanishes_before_it_is_read_is_skipped(tmp_path, monkeypatch) -> None:
    from fyrr_connectors import local_files

    root = tmp_path / "root"
    root.mkdir()
    for name in ("gone.txt", "kept.txt"):
        (root / name).write_text(name)
    writer = Writer()
    writer.sync([root])
    writer.commit()
    (root / "kept.txt").write_text("changed")
    walk = local_files._walk

    def vanishing(base):
        for path in walk(base):
            if path.name == "gone.txt":
                path.unlink()
            yield path

    monkeypatch.setattr(local_files, "_walk", vanishing)
    changes = writer.sync([root])
    assert {change["root_id"]: change["op"] for change in changes} == {
        "gone.txt": "delete",
        "kept.txt": "upsert",
    }


def test_a_deep_tree_is_walked_without_recursion(tmp_path) -> None:
    import sys

    root = tmp_path / "root"
    deep = root
    root.mkdir()
    for _ in range(sys.getrecursionlimit() + 100):
        deep = deep / "d"
        deep.mkdir()
    (root / "top.txt").write_text("top")
    (root / "d" / "near.txt").write_text("near")
    writer = Writer()
    writer.sync([root])
    assert sorted(writer.commit()) == ["d/near.txt", "top.txt"]


def test_a_directory_replaced_by_a_link_before_its_walk_is_not_followed(
    tmp_path, monkeypatch
) -> None:
    import shutil

    root, outside = tmp_path / "root", tmp_path / "outside"
    (root / "sub").mkdir(parents=True)
    outside.mkdir()
    (outside / "secret.txt").write_text("outside")
    (root / "top.txt").write_text("top")

    def replace() -> None:
        shutil.rmtree(root / "sub")
        (root / "sub").symlink_to(outside, target_is_directory=True)

    _after_first_listing(monkeypatch, replace)
    writer = Writer()
    writer.sync([root])
    assert sorted(writer.commit()) == ["top.txt"]


def test_a_file_whose_row_is_over_a_batch_is_quarantined(tmp_path: Path) -> None:
    """A batch limit of 1 MiB with a text limit one byte under it, as validation
    allows: a file at the text limit is not quarantined for its text, but its
    row is over a batch, which fyrr refuses on every retry. It is quarantined."""
    root = tmp_path / "root"
    root.mkdir()
    (root / "big.txt").write_bytes(b"a" * ((1 << 20) - 1))
    limits = Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=(1 << 20) - 1)
    connector = LocalFiles(
        SourceContext(
            source_id="files",
            permissions="fixed",
            readers=("grp:a",),
            settings=NoConfig(),
            scope=LocalFilesScope.parse({"paths": [str(root)]}),
            limits=limits,
        )
    )
    (batch,) = connector.content(None)
    assert batch.changes.get_total_buffer_size() <= limits.max_bytes
    (change,) = rows_to_json(batch.changes)
    assert [section["text"] for section in change["sections"]] == ["\0"]


def test_the_largest_marker_fits_the_bound_config_validation_reserves(tmp_path: Path) -> None:
    """Config validation leaves room in a batch for a local-files quarantine
    marker beside the readers (`LOCAL_FILES_MARKER_BYTES`): the marker this
    connector emits for an oversized file, with a root ID and a source URI at
    their contract maxima, fits it."""
    import re

    from fyrr_connectors.validate import MAX_ID_BYTES, MAX_URI_BYTES

    rust = Path(__file__).parents[2] / "crates/fyrr-core/src/config/validation.rs"
    (bound,) = re.findall(r"const LOCAL_FILES_MARKER_BYTES: u64 = ([0-9_]+);", rust.read_text())
    # A root ID of 512 bytes, in path components of at most 255.
    relative = "/".join(("a" * 250, "b" * 250, "c" * (MAX_ID_BYTES - 502)))
    # A base deep enough that `file://` and the file's path take 4,096 bytes.
    base = tmp_path
    left = MAX_URI_BYTES - len("file://") - len(str(tmp_path)) - 1 - len(relative)
    while left > 1:
        part = min(255, left - 1)
        base = base / ("d" * part)
        left -= part + 1
    base = base / ("e" * left) if left else base
    (base / relative).parent.mkdir(parents=True)
    (base / relative).write_bytes(b"too long for the text limit")
    connector = LocalFiles(
        SourceContext(
            source_id="files",
            permissions="fixed",
            readers=(),
            settings=NoConfig(),
            scope=LocalFilesScope.parse({"paths": [str(base)]}),
            limits=Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=16),
        )
    )
    (batch,) = connector.content(None)
    (change,) = rows_to_json(batch.changes)
    assert len(change["root_id"].encode()) == MAX_ID_BYTES
    assert len(change["metadata"]["source_uri"].encode()) == MAX_URI_BYTES
    assert [section["text"] for section in change["sections"]] == ["\0"]
    size = batch.changes.get_total_buffer_size()
    assert size <= int(bound.replace("_", "")), size


def test_each_file_is_built_and_checked_once(tmp_path: Path, monkeypatch) -> None:
    from fyrr_connectors import arrow

    for index in range(300):
        (tmp_path / f"doc-{index:03}.md").write_text(f"Note {index}. " * 20)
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
    emitted = Writer().sync([tmp_path])
    assert len(emitted) == 300
    # The test's own `rows_to_json` reads the batches; it checks nothing.
    assert counts == {"built": 300, "checked": 300}


def test_the_revision_view_is_read_whole_within_a_limit() -> None:
    pages = iter([[("a", "1"), ("b", "2")], [("c", "3")], []])
    context = SourceContext(
        source_id="files",
        permissions="fixed",
        readers=("grp:a",),
        settings=NoConfig(),
        scope=LocalFilesScope.parse({"paths": ["/"]}),
        limits=LIMITS,
        next_revisions=lambda: next(pages),
    )
    assert context.all_revisions(3, ValueError("view_limit")) == {"a": "1", "b": "2", "c": "3"}
    pages = iter([[("a", "1"), ("b", "2")], [("c", "3")], []])
    try:
        context.all_revisions(2, ValueError("view_limit"))
    except ValueError as error:
        assert str(error) == "view_limit"
    else:
        raise AssertionError("a view over the limit was read")
