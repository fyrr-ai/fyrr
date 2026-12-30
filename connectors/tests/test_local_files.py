"""Local files whose configured roots change between syncs."""

import hashlib
from pathlib import Path

import pytest

from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.connector import Limits, SourceContext
from fyrr_connectors.local_files import LocalFiles, LocalFilesScope, LocalFilesSettings

LIMITS = Limits(max_rows=256, max_bytes=1 << 20, document_max_bytes=1 << 16)


class Writer:
    """The revision view of a writer: published revisions, then pending changes."""

    def __init__(self) -> None:
        self.published: dict[str, tuple[str, str]] = {}
        self.pending: dict[str, tuple[str, str] | None] = {}

    def view(self) -> dict[str, str]:
        merged = {**self.published, **self.pending}
        return {root: value[0] for root, value in merged.items() if value is not None}

    def connector(
        self,
        paths: list[Path],
        *,
        include: list[str] | None = None,
        exclude: list[str] | None = None,
        metadata: bool = False,
        markdown_sections: bool = False,
        include_documents: bool = False,
        limits: Limits = LIMITS,
        permissions: str = "fixed",
    ) -> LocalFiles:
        view = self.view()
        pages = iter([list(view.items())])
        raw_scope: dict[str, object] = {"paths": [str(path) for path in paths]}
        raw_scope["include_documents"] = include_documents
        if include is not None:
            raw_scope["include"] = include
        if exclude is not None:
            raw_scope["exclude"] = exclude
        return LocalFiles(
            SourceContext(
                source_id="files",
                permissions=permissions,
                readers=("grp:a",) if permissions == "fixed" else (),
                settings=LocalFilesSettings.parse(
                    {"metadata": metadata, "markdown_sections": markdown_sections}
                ),
                scope=LocalFilesScope.parse(raw_scope),
                limits=limits,
                lookup_revisions=lambda roots: {r: view[r] for r in roots if r in view},
                next_revisions=lambda: next(pages, []),
            )
        )

    def sync(self, paths: list[Path], **options) -> list[dict]:
        """One content sync; the changes it emitted."""
        emitted = []
        for batch in self.connector(paths, **options).content(None):
            for change in rows_to_json(batch.changes):
                emitted.append(change)
                if change["op"] == "delete":
                    self.pending[change["root_id"]] = None
                else:
                    uri = change["metadata"]["source_uri"]
                    self.pending[change["root_id"]] = (change["source_revision"], uri)
        return emitted

    def listing(self, paths: list[Path]) -> list[str]:
        return [root for part in self.connector(paths).listing(None) for root in part.root_ids]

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


@pytest.mark.parametrize("unmounted", ["before", "during"])
def test_an_emptied_root_keeps_its_documents(tmp_path: Path, monkeypatch, unmounted: str) -> None:
    from fyrr_connectors import local_files

    a, b = tmp_path / "a", tmp_path / "b"
    for root in (a, b):
        (root / "sub").mkdir(parents=True)
        (root / "sub" / "one.txt").write_text("one")
        (root / "two.txt").write_text("two")
    writer = Writer()
    writer.sync([a, b])
    writer.commit()

    def unmount() -> None:
        b.rename(tmp_path / "disk")
        b.mkdir()

    (a / "two.txt").unlink()
    if unmounted == "before":
        unmount()
    else:
        walk = local_files._walk

        def interrupted(base, *args):
            for path in walk(base, *args):
                if base == b and b.joinpath("two.txt").exists():
                    unmount()
                yield path

        monkeypatch.setattr(local_files, "_walk", interrupted)
    for kind in (writer.sync, writer.listing):
        with pytest.raises(ValueError, match="local_files_root_empty"):
            kind([a, b])
    # Another root still loses a file that is gone.
    assert writer.pending == {"0/two.txt": None}
    assert sorted(writer.commit()) == ["0/sub/one.txt", "1/sub/one.txt", "1/two.txt"]
    # IDs that name no root of the new `paths` may be of the empty one.
    with pytest.raises(ValueError, match="local_files_root_empty"):
        writer.sync([b])
    assert writer.pending == {}
    # Any file lets the deletes through, also one that is no document.
    (b / ".emptied").touch()
    assert writer.listing([a, b]) == ["0/sub/one.txt", "1/.emptied"]
    writer.sync([a, b])
    assert sorted(writer.commit()) == ["0/sub/one.txt"]
    # Without the empty root, the rest goes as before.
    (b / ".emptied").unlink()
    writer.sync([a])
    assert sorted(writer.commit()) == ["sub/one.txt"]


def test_an_entry_that_cannot_be_classified_fails_the_walk_and_deletes_nothing(
    tmp_path: Path, monkeypatch
) -> None:
    import errno
    import os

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


@pytest.mark.parametrize("replace_root", [False, True])
def test_personal_scan_stays_in_its_open_folder(tmp_path: Path, replace_root: bool) -> None:
    from dataclasses import replace

    parent = tmp_path / "parent"
    root = parent / "notes"
    (root / "sub").mkdir(parents=True)
    (root / "a.md").write_text("first")
    (root / "sub/b.md").write_text("second")
    info = root.stat()
    context = Writer().connector([root]).context
    connector = LocalFiles(
        replace(
            context,
            settings=LocalFilesSettings(personal_folder=f"{info.st_dev}:{info.st_ino}"),
            limits=replace(LIMITS, max_rows=1),
        )
    )
    if not replace_root:
        parent.chmod(0o311)
        try:
            assert [rid for b in connector.listing(None) for rid in b.root_ids] == [
                "a.md",
                "sub/b.md",
            ]
            assert len(list(connector.content(None))) == 2
        finally:
            parent.chmod(0o700)
        return

    batches = connector.content(None)
    assert rows_to_json(next(batches).changes)[0]["root_id"] == "a.md"
    root.rename(parent / "original")
    (root / "sub").mkdir(parents=True)
    (root / "sub/b.md").write_text("outside")
    (root / "sub/c.md").write_text("outside")
    with pytest.raises(ValueError, match="source_unavailable"):
        for batch in batches:
            for row in rows_to_json(batch.changes):
                assert row["sections"] == [{"text": "second"}]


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
            settings=LocalFilesSettings(),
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
            settings=LocalFilesSettings(),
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
    bound_bytes = int(bound.replace("_", ""))
    assert size <= bound_bytes, size

    # With metadata=True and a 255-byte filename stem, the fallback strips
    # title/updated_at when needed so the marker still fits LOCAL_FILES_MARKER_BYTES.
    long_rel = "/".join(("a" * 250, "c" * (MAX_ID_BYTES - 507), "b" * 255))
    long_base = tmp_path / "meta"
    left_meta = MAX_URI_BYTES - len("file://") - len(str(long_base)) - 1 - len(long_rel)
    while left_meta > 1:
        part = min(255, left_meta - 1)
        long_base = long_base / ("d" * part)
        left_meta -= part + 1
    long_base = long_base / ("e" * left_meta) if left_meta else long_base
    (long_base / long_rel).parent.mkdir(parents=True)
    (long_base / long_rel).write_bytes(b"too long for the text limit")
    meta_connector = LocalFiles(
        SourceContext(
            source_id="files",
            permissions="fixed",
            readers=(),
            settings=LocalFilesSettings(metadata=True, markdown_sections=True),
            scope=LocalFilesScope.parse({"paths": [str(long_base)]}),
            limits=Limits(max_rows=256, max_bytes=bound_bytes, document_max_bytes=16),
        )
    )
    (meta_batch,) = meta_connector.content(None)
    assert meta_batch.changes.get_total_buffer_size() <= bound_bytes
    (meta_change,) = rows_to_json(meta_batch.changes)
    assert [section["text"] for section in meta_change["sections"]] == ["\0"]
    assert "title" not in meta_change["metadata"]
    assert "updated_at" not in meta_change["metadata"]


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
        settings=LocalFilesSettings(),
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


def test_exclude_prunes_directories_skips_files_deletes_and_filters_listing(
    tmp_path: Path, monkeypatch
) -> None:
    import os

    from fyrr_connectors import testkit

    root = tmp_path / "vault"
    pruned_dirs = [
        root / ".git",
        root / "node_modules",
        root / "pkg" / "node_modules",
        root / "target",
        root / ".venv",
        root / ".obsidian",
        root / ".trash",
        root / "drafts",
        root / "a" / "exact",
    ]
    for directory in pruned_dirs:
        (directory / "nested").mkdir(parents=True)
        (directory / "nested" / "ignored.md").write_text("ignored")
    (root / "sub").mkdir()
    (root / "sub" / "rootonly").mkdir()
    (root / "sub" / "rootonly" / "kept.md").write_text("nested rootonly kept")
    (root / "rootonly").mkdir()
    (root / "rootonly" / "ignored.md").write_text("top rootonly ignored")
    (root / "keep.md").write_text("keep")
    (root / "sub" / "keep.txt").write_text("keep")
    (root / "sub" / "wip.draft.md").write_text("draft")
    (root / "sub" / "scratch.tmp").write_text("tmp")
    (root / "sub" / "secret.txt").write_text("secret")

    excludes = [
        ".git/**",
        "node_modules/**",
        "**/node_modules/**",
        "target/**",
        ".venv/**",
        ".obsidian/**",
        ".trash/**",
        "drafts/**",
        "/rootonly/",
        "a/exact",
        "*.tmp",
        "**/*.draft.md",
        "secret.txt",
    ]
    pruned_paths = {str(directory) for directory in (*pruned_dirs, root / "rootonly")}
    real_open = os.open

    def guarded_open(path, flags, *args, **kwargs):
        if str(path) in pruned_paths:
            raise PermissionError(f"excluded directory opened: {path}")
        return real_open(path, flags, *args, **kwargs)

    # Also lock an excluded directory on disk when running unprivileged.
    locked = root / ".git"
    os.chmod(locked, 0o000)
    monkeypatch.setattr(os, "open", guarded_open)
    try:
        writer = Writer()
        writer.sync([root], exclude=excludes)
        assert sorted(writer.commit()) == ["keep.md", "sub/keep.txt", "sub/rootonly/kept.md"]

        listing = testkit.run_sync(
            "local-files",
            "reconcile",
            scope={"paths": [str(root)], "exclude": excludes},
            readers=("grp:a",),
        )
        listed = [rid for doc in listing.documents for rid in doc["body"]["root_ids"]]
        assert listed == ["keep.md", "sub/keep.txt", "sub/rootonly/kept.md"]

        # A previously indexed file that later matches `exclude` is deleted.
        changes = writer.sync([root], exclude=[*excludes, "sub/keep.txt"])
        assert [(c["root_id"], c["op"]) for c in changes] == [("sub/keep.txt", "delete")]
        assert sorted(writer.commit()) == ["keep.md", "sub/rootonly/kept.md"]
    finally:
        os.chmod(locked, 0o755)


def test_metadata_title_and_updated_at(tmp_path: Path) -> None:
    import os
    import unicodedata

    from fyrr_connectors.validate import MAX_METADATA_VALUE_BYTES

    stamp = 1_700_000_000
    decomposed = unicodedata.normalize("NFD", "účtenka.txt")
    files = {
        decomposed: "Body.",
        "\u0958लम.txt": "Body.",
        "fm_unquoted.md": "---\ntitle: Příliš žluťoučký kůň\n---\n# Ignored H1\nBody.\n",
        "fm_single.md": "---\ntitle: 'Alice''s Note: Part 1'\n---\nBody.\n",
        "fm_double.md": '---\ntitle: "Quoted \\"Title\\""\n...\nBody.\n',
        "fm_nested.md": '---\nauthor:\n  title: Lead\ntitle: ""\n---\n# Real H1 ##\nBody.\n',
        "h1_after_fence.md": (
            "```sh\n# fake in backticks\n```\n"
            "~~~\n# fake in tildes\n~~~\n"
            "# Skutečný nadpis ###\nBody.\n"
        ),
        "h2_only.md": "## Only H2\nBody.\n",
        "plain.txt": "# Heading in text file\nBody.\n",
        "Příliš žlutý_kůň-42.txt": "Body.",
        ".notes": "Hidden",
        "README": "No extension",
        "same-title.md": "---\ntitle: Same Title\n---\nBody.",
        "same_heading.md": "Intro\n# Same heading ###\nBody.",
        "first line.md": "first line\nBody.",
        "globex-invoice-7731.md": "# Payment\nBody.",
        "long_fm.md": f"---\ntitle: {'ž' * 600}\n---\nBody.\n",
    }
    for name, body in files.items():
        path = tmp_path / name
        path.write_text(body, encoding="utf-8")
        os.utime(path, (stamp, stamp))

    (tmp_path / "empty.txt").write_bytes(b"")
    bad_utf8 = tmp_path / "broken.md"
    bad_utf8.write_bytes(b"bad\xffbytes")
    os.utime(bad_utf8, (stamp, stamp))

    oversized = tmp_path / "huge.md"
    oversized.write_bytes(b"x" * (LIMITS.document_max_bytes + 1))
    os.utime(oversized, (stamp, stamp))

    # Default settings keep null metadata and single-section documents (backward compatible).
    default_writer = Writer()
    default_changes = {c["root_id"]: c for c in default_writer.sync([tmp_path])}
    assert default_changes["fm_unquoted.md"]["metadata"].get("title") is None
    assert default_changes["fm_unquoted.md"]["metadata"].get("updated_at") is None
    for name, body in files.items():
        assert default_changes[name]["sections"] == [{"text": body}]

    # Opt-in metadata extracts titles (with YAML edge cases) and updated_at.
    extra = {
        "fm_comment_only.md": "---\ntitle: # just a comment\n---\n  # Indented H1\nBody.\n",
        "fm_inline_comment.md": "---\ntitle: Hello World # trailing note\n---\nBody.\n",
        "fm_list.md": "---\ntitle: [one, two]\n---\n# C#\nBody.\n",
        "fm_block_comment.md": "---\ntitle: | # block scalar\n  ignored\n---\n# Block Fallback\n",
        "fm_indented_fence.md": (
            "---\nsummary: |\n  ---\n# YAML comment\ntitle: Actual title\n---\n# Real heading\n"
        ),
        "bom_h1.md": "\ufeff# BOM Heading\nBody.\n",
        "padded.md": f"---\ntitle: a{' ' * 25_000}b\n---\n# h{' ' * 25_000}z\nBody.\n",
        "fm_unicode_esc.md": '---\ntitle: "\\u010caj o p\\u00e1t\\u00e9"\n---\nBody.\n',
    }
    for name, body in extra.items():
        path = tmp_path / name
        path.write_text(body, encoding="utf-8")
        os.utime(path, (stamp, stamp))

    writer = Writer()
    changes = {c["root_id"]: c for c in writer.sync([tmp_path], metadata=True)}
    writer.commit()

    assert changes["fm_unquoted.md"]["metadata"]["title"] == "Příliš žluťoučký kůň"
    assert changes["fm_single.md"]["metadata"]["title"] == "Alice's Note: Part 1"
    assert changes["fm_double.md"]["metadata"]["title"] == 'Quoted "Title"'
    assert changes["fm_nested.md"]["metadata"]["title"] == "Real H1"
    assert changes["fm_comment_only.md"]["metadata"]["title"] == "Indented H1"
    assert changes["fm_inline_comment.md"]["metadata"]["title"] == "Hello World"
    assert changes["fm_list.md"]["metadata"]["title"] == "C#"
    assert changes["fm_block_comment.md"]["metadata"]["title"] == "Block Fallback"
    assert changes["fm_indented_fence.md"]["metadata"]["title"] == "Actual title"
    assert changes["bom_h1.md"]["metadata"]["title"] == "BOM Heading"
    assert changes["padded.md"]["metadata"]["title"] == "a"
    assert changes["fm_unicode_esc.md"]["metadata"]["title"] == "Čaj o páté"
    assert changes["h1_after_fence.md"]["metadata"]["title"] == "Skutečný nadpis"
    assert changes["h2_only.md"]["metadata"]["title"] == "h2_only"
    assert changes["plain.txt"]["metadata"]["title"] == "plain"
    assert "empty.txt" not in changes
    for name in ("Příliš žlutý_kůň-42.txt", ".notes", "README", "globex-invoice-7731.md"):
        assert changes[name]["sections"] == [{"text": f"{Path(name).stem}\n\n{files[name]}"}]
    for name in ("same-title.md", "same_heading.md", "first line.md"):
        assert changes[name]["sections"] == [{"text": files[name]}]
    # A name with separate accents keeps its bytes in the ID, and the text is what people type.
    # Composition never makes a name longer or takes its letters apart.
    assert decomposed != "účtenka.txt"
    for name, shown in ((decomposed, "účtenka"), ("\u0958लम.txt", "\u0958लम")):
        assert changes[name]["sections"] == [{"text": f"{shown}\n\nBody."}]
        assert changes[name]["metadata"]["title"] == shown
    long_title = changes["long_fm.md"]["metadata"]["title"]
    assert len(long_title.encode("utf-8")) <= MAX_METADATA_VALUE_BYTES
    assert long_title == "ž" * (MAX_METADATA_VALUE_BYTES // 2)

    for root_id, change in changes.items():
        assert change["metadata"]["updated_at"] == "2023-11-14T22:13:20Z", root_id

    for quarantined, stem in (("broken.md", "broken"), ("huge.md", "huge")):
        assert changes[quarantined]["sections"] == [{"text": "\0"}]
        assert changes[quarantined]["metadata"]["title"] == stem

    # Changing mtime under metadata=True advances source_revision (including 1 us deltas).
    ns_base = 1_100_000_000_000_000_000
    os.utime(tmp_path / "fm_unquoted.md", ns=(ns_base + 1_000, ns_base + 1_000))
    touched = writer.sync([tmp_path], metadata=True)
    assert [c["root_id"] for c in touched] == ["fm_unquoted.md"]
    assert touched[0]["metadata"]["updated_at"] == "2004-11-09T11:33:20.000001Z"
    assert touched[0]["source_revision"] != changes["fm_unquoted.md"]["source_revision"]
    os.utime(tmp_path / "fm_unquoted.md", ns=(ns_base + 2_000, ns_base + 2_000))
    touched_us = writer.sync([tmp_path], metadata=True)
    assert [c["root_id"] for c in touched_us] == ["fm_unquoted.md"]
    assert touched_us[0]["metadata"]["updated_at"] == "2004-11-09T11:33:20.000002Z"
    assert touched_us[0]["source_revision"] != touched[0]["source_revision"]
    # Enabling markdown_sections also advances source_revision for existing files.
    re_extracted = writer.sync([tmp_path], metadata=True, markdown_sections=True)
    assert len(re_extracted) == len(changes)


@pytest.mark.parametrize("name", ["čaj.txt", "čaj.md"])
def test_file_name_yields_to_the_document_byte_limit(tmp_path: Path, name: str) -> None:
    # The prefix needs six bytes. Count the body across all sections in UTF-8.
    path = tmp_path / name
    header = "# A\n## B\n" if path.suffix == ".md" else ""
    size = LIMITS.document_max_bytes - (8 if header else 0)
    for spare in (5, 6):
        body = header + "ž" + "x" * (size - spare - 2)
        path.write_text(body)
        [plain] = Writer().sync([tmp_path], markdown_sections=True)
        [named] = Writer().sync([tmp_path], metadata=True, markdown_sections=True)
        expected = plain["sections"]
        if spare == 6:
            expected[0]["text"] = "čaj\n\n" + expected[0]["text"]
        assert named["sections"] == expected


def test_file_name_yields_to_the_commit_group_limit(tmp_path: Path) -> None:
    from dataclasses import replace

    # The name adds a fourteenth 16 KiB chunk. Each keyword-only record costs 2 KiB.
    path = tmp_path / "acme-framework-agreement.txt"
    body = "bordercases " + "a " * 106_490
    path.write_text(body)
    limits = Limits(
        max_rows=256,
        document_max_bytes=220 << 10,
        max_bytes=251 << 10,
        change_max_bytes=(251 - 16) << 10,
        record_bytes=2048,
    )
    raised = replace(limits, max_bytes=255 << 10, change_max_bytes=(255 - 16) << 10)
    writer = Writer()
    [original] = writer.sync([tmp_path], metadata=True, limits=limits)
    assert original["sections"] == [{"text": body}]
    writer.commit()
    assert not writer.sync([tmp_path], metadata=True, limits=limits)
    [updated] = writer.sync([tmp_path], metadata=True, limits=raised)
    assert updated["sections"] == [{"text": f"{path.stem}\n\n{body}"}]

    writer.sync([tmp_path], markdown_sections=True, limits=limits)
    writer.commit()
    assert not writer.sync([tmp_path], markdown_sections=True, limits=raised)


@pytest.mark.parametrize("body", ["\ufeff", "\ufeff \t\n", "\ufeff\ufeff"])
def test_bom_without_text_has_no_searchable_name(tmp_path: Path, body: str) -> None:
    (tmp_path / "emptymarker.md").write_text(body)
    assert not Writer().sync([tmp_path], metadata=True)


@pytest.mark.parametrize(
    ("name", "body"),
    [
        ("Füße.md", "# FÜSSE\nBody."),
        ("Escaped.md", '---\ntitle: "\\u0045scaped"\n---\nBody.'),
    ],
)
def test_markdown_keeps_name_missing_from_indexed_text(
    tmp_path: Path, name: str, body: str
) -> None:
    (tmp_path / name).write_text(body)
    [change] = Writer().sync([tmp_path], metadata=True)
    assert change["sections"] == [{"text": f"{Path(name).stem}\n\n{body}"}]


def _publish_v1(writer: Writer, path: Path, permissions: str = "fixed") -> None:
    import os
    from hashlib import sha256

    os.utime(path, (1_700_000_000, 1_700_000_000))
    # The published v1 revision includes the readers, URI, raw bytes and metadata tag.
    digest = sha256()
    readers = [b"grp:a"] if permissions == "fixed" else []
    for token in [*readers, path.as_uri().encode()]:
        digest.update(len(token).to_bytes(8, "big") + token)
    tag = b"v1:meta=1:md=0:mtime=2023-11-14T22:13:20.000000+00:00"
    digest.update(path.read_bytes() + len(tag).to_bytes(8, "big") + tag)
    writer.published[path.name] = (digest.hexdigest(), path.as_uri())


def test_metadata_upgrade_republishes_only_files_that_gain_a_name(tmp_path: Path) -> None:
    writer = Writer()
    for name, body in (
        ("acme-framework-agreement.txt", "Terms"),
        ("same-title.md", "# Same title\nBody"),
        ("full.txt", "x" * LIMITS.document_max_bytes),
    ):
        path = tmp_path / name
        path.write_text(body)
        _publish_v1(writer, path)

    [change] = writer.sync([tmp_path], metadata=True)
    assert change["sections"] == [{"text": "acme-framework-agreement\n\nTerms"}]
    writer.commit()
    assert not writer.sync([tmp_path], metadata=True)


def _agreement(work: str, uri_bytes: int) -> Path:
    # Pin the URI length because it counts towards the group budget.
    name = "acme-framework-agreement.txt"
    base = Path(work) / ("d" * (uri_bytes - len((Path(work) / name).as_uri()) - 1))
    base.mkdir()
    return base / name


@pytest.mark.parametrize("permissions", ["fixed", "sync"])
@pytest.mark.parametrize("group", [253 << 10, 200_000])
def test_upgrade_keeps_a_file_without_room_for_a_replacement(permissions, group) -> None:
    from dataclasses import replace
    from tempfile import TemporaryDirectory

    # A replacement adds 93 bytes for the prior revision even without the name.
    if group == 200_000:
        size = 162_668 if permissions == "fixed" else 162_600
        document, uri = 199_999, 78
    else:
        size, document, uri = 213_466, 220 << 10, 127
    limits = Limits(
        max_rows=256,
        document_max_bytes=document,
        max_bytes=group,
        change_max_bytes=group - (16 << 10),
        record_bytes=2048,
    )
    raised = replace(limits, max_bytes=256 << 10, change_max_bytes=240 << 10)
    with TemporaryDirectory(dir="/tmp") as work:
        path = _agreement(work, uri)
        body = "bordercases " + "a " * ((size - 12) // 2)
        path.write_text(body)
        writer = Writer()
        _publish_v1(writer, path, permissions)

        def sync(budget):
            return writer.sync([path.parent], metadata=True, limits=budget, permissions=permissions)

        assert not sync(limits)
        assert not sync(limits)
        [change] = sync(raised)
        assert change["sections"] == [{"text": f"{path.stem}\n\n{body}"}]
        writer.commit()
        assert not sync(raised)


@pytest.mark.parametrize(
    ("permissions", "size", "uri"), [("fixed", 162_596, 89), ("sync", 162_561, 85)]
)
def test_edit_after_name_upgrade_fits_the_original_group(permissions, size, uri) -> None:
    import json
    import os
    from tempfile import TemporaryDirectory

    limits = Limits(
        max_rows=256,
        document_max_bytes=199_999,
        max_bytes=200_000,
        change_max_bytes=200_000 - (16 << 10),
        record_bytes=2048,
    )
    with TemporaryDirectory(dir="/tmp") as work:
        path = _agreement(work, uri)
        path.write_text("startertext")
        writer = Writer()
        _publish_v1(writer, path, permissions)
        [named] = writer.sync([path.parent], metadata=True, limits=limits, permissions=permissions)
        writer.commit()
        # The writer adds the prior revision before weighing the edit and its ten chunks.
        path.write_text("bordercases " + "a" * (size - 12))
        os.utime(path, (1_700_000_000, 1_700_000_000))
        [edit] = writer.sync([path.parent], metadata=True, limits=limits, permissions=permissions)
        assert edit["sections"][0]["text"].endswith(path.read_text())
        edit["expected_prior_revision"] = named["source_revision"]
        encoded = json.dumps(edit, separators=(",", ":")).encode()
        assert len(encoded) + 10 * limits.record_bytes <= limits.change_max_bytes


def test_include_keeps_path_match_semantics(tmp_path: Path) -> None:
    for rel in ("a.md", "docs/y.md", "docs/private/z.md", "team/docs/x.md"):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)

    assert sorted(c["root_id"] for c in Writer().sync([tmp_path], include=["docs/*.md"])) == [
        "docs/y.md",
        "team/docs/x.md",
    ]
    assert sorted(c["root_id"] for c in Writer().sync([tmp_path], include=["./*.md"])) == [
        "a.md",
        "docs/private/z.md",
        "docs/y.md",
        "team/docs/x.md",
    ]
    assert sorted(c["root_id"] for c in Writer().sync([tmp_path], include=["docs/**"])) == [
        "docs/y.md",
        "team/docs/x.md",
    ]
    assert Writer().sync([tmp_path], include=["/docs/*.md"]) == []
    with pytest.raises(ValueError):
        Writer().sync([tmp_path], include=[""])


def test_a_path_that_is_no_valid_id_gets_a_digest(tmp_path: Path) -> None:
    import os
    from hashlib import sha256

    from fyrr_connectors import testkit

    folder = "ž" * 100
    refused = {
        "trail.txt ": "trail",
        "two\nlines.txt": "two lines",
        os.fsdecode(b"caf\xe9.txt"): "caf?",
        f"{folder}/{folder}/{folder}.txt": folder,
    }
    # The percent-encoded URI of the last one is over 4,096 bytes.
    for name in ("plain.txt", *refused, "/".join([folder] * 8)):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(name, errors="replace")

    for paths, prefix in (([tmp_path], ""), ([tmp_path, tmp_path / folder], "0/")):
        expected = {f"{prefix}plain.txt": "plain"}
        for name, title in refused.items():
            digest = sha256(os.fsencode(prefix + name)).hexdigest()
            expected[f"sha256//{digest}"] = title
        writer = Writer()
        rows = {row["root_id"]: row for row in writer.sync(paths, metadata=True)}
        assert {r: row["metadata"]["title"] for r, row in rows.items() if r in expected} == expected
        writer.commit()
        assert not writer.sync(paths, metadata=True)
        scope = {"paths": [str(path) for path in paths]}
        [listing] = testkit.run_sync("local-files", "reconcile", scope=scope).documents
        assert sorted(listing["body"]["root_ids"]) == sorted(rows)


ROLLING = (
    "WEBVTT\n"
    "Kind: captions\n"
    "\n"
    "00:00:00.160 --> 00:00:02.310 align:start position:0%\n"
    " \n"
    "so<00:00:00.480><c> today</c>\n"
    "\n"
    "00:00:02.310 --> 00:00:02.320 align:start position:0%\n"
    "so today\n"
    " \n"
    "\n"
    "00:00:02.330 --> 00:00:05.000 align:start position:0%\n"
    "so today\n"
    "we<00:00:02.500><c> start</c>\n"
)


@pytest.mark.parametrize(
    ("name", "text", "sections"),
    [
        (
            "whisper.vtt",
            "WEBVTT\n\n00:00.000 --> 00:04.500\nTea &amp; cake\n\n00:29.990 --> 00:33.000\nyet\n\n"
            "00:30.000 --> 00:35.000\nthen\n\n01:02:05.000 --> 01:02:09.000\nlate\n",
            [
                (0, "[0:00:00]\nTea & cake\nyet"),
                (30, "[0:00:30]\nthen"),
                (3725, "[1:02:05]\nlate"),
            ],
        ),
        (
            "studio.SRT",
            "\ufeff1\r\n00:00:07,000 --> 00:00:09,000\r\n<i>Dobrý den</i> 你好\r\n\r\nstále\r\n\r\n"
            "2\r\n00:00:37,000 --> 00:00:39,000\r\n42\r\n",
            [(7, "[0:00:07]\nDobrý den 你好\nstále"), (37, "[0:00:37]\n42")],
        ),
        ("rolling.vtt", ROLLING, [(0, "[0:00:00]\nso today\nwe start")]),
        (
            "speakers.vtt",
            "\ufeffWEBVTT - talk\n\nNOTE hidden\nhidden\n\nintro\n00:01.000 --> 00:02.000\n"
            "<v.loud Anna Nová>Hi</v> 5 &lt; 6\n\nNOTE bye\n",
            [(1, "[0:00:01]\nAnna Nová: Hi 5 < 6")],
        ),
        (
            "unsorted.srt",
            "1\n00:01:00,000 --> 00:01:02,000\nb\n2\n00:00:01,000 --> 00:00:02,000\na\n",
            [(1, "[0:00:01]\na"), (60, "[0:01:00]\nb\n2")],
        ),
        (
            "code.srt",
            "1\n00:00:01,000-->00:00:02\n{\\an8}File --> Save as Vec<u8> <b>now</b> &gt;&copy=1\n"
            "2025 --> 2026\n9:00 --> 9:30 talk\n"
            "0:10:30 --> &#9999999999999999999999999999999999;\n \n"
            "00:00:02,000 --> 00:00:03,000\n1984\n\n00:00:09,000 --> 00:00:10,000\nyear\n",
            [
                (
                    1,
                    "[0:00:01]\nFile --> Save as Vec<u8> now >&copy=1\n2025 --> 2026\n"
                    "9:00 --> 9:30 talk\n"
                    "0:10:30 --> &#9999999999999999999999999999999999;\n1984\nyear",
                )
            ],
        ),
        (
            "repeat.srt",
            "1\n-00:00:05,500 --> 00:00:01,000\nNo.\n \n2 \n00:00:01,000 --> 00:00:04,0000\nNo.\n\n"
            "3\n25:00:00,000 --> 25:00:01,000\nNo.\n",
            [(0, "[0:00:00]\nNo.\nNo."), (90000, "[25:00:00]\nNo.")],
        ),
        (
            "gap.vtt",
            "WEBVTT\r\r\n\r\r\n00:01.000 --> 00:02.000\r\r\none\r\r\ntwo\r\r\n",
            [(1, "[0:00:01]\none\ntwo")],
        ),
        ("blank.srt", "\ufeff \r\n", []),
        ("silent.srt", "1\n00:00:01,000 --> 00:00:02,000\n<i></i>\n", []),
        ("header.vtt", "WEBVTT\n", []),
        ("silent.vtt", "WEBVTT\n\nid\n00:01.000 --> 00:02.000\n\nNOTE hidden\nhidden\n", []),
        ("no-header.vtt", "00:01.000 --> 00:02.000\nx\n", None),
        (
            "bad-time.vtt",
            "WEBVTT\n\n00:01.000 --> 00:02.000\nx\n\n00:00:01:12 --> 00:00:02:00\ny\n",
            None,
        ),
        ("stray.vtt", "WEBVTT\n\n00:01.000 --> 00:02.000\n\nspeech\n", None),
        (
            "arrow.srt",
            "00:00:01,000 --> 00:00:02,000\nx\n\n00:00:03, 000 -> 00:00:04,000\ny\n",
            None,
        ),
        ("prose.srt", "not subtitles\n", None),
    ],
)
def test_subtitles_are_grouped_by_time(
    tmp_path: Path, name: str, text: str, sections: list[tuple[int, str]] | None
) -> None:
    (tmp_path / name).write_text(text, newline="")

    files = Writer().connector([tmp_path])
    changes = [row for batch in files.content(None) for row in rows_to_json(batch.changes)]
    assert files._without_text() == (1 if sections == [] else 0)

    if not sections:
        assert [change["sections"] for change in changes] == (
            [] if sections == [] else [[{"text": "\0"}]]
        )
        return
    assert [
        (section["location"]["kind"], section["location"]["index"], section["text"])
        for section in changes[0]["sections"]
    ] == [("time", start, body) for start, body in sections]
    assert all(s["text"].startswith(f"[{s['location']['label']}]") for s in changes[0]["sections"])


def test_subtitles_indexed_as_plain_text_are_read_again_once(tmp_path: Path) -> None:
    writer = Writer()
    for name in ("talk.vtt", "talk.txt"):
        path = tmp_path / name
        path.write_text("WEBVTT\n\n00:01.000 --> 00:02.000\nhi\n")
        fingerprint = hashlib.sha256()
        for token in (b"grp:a", path.absolute().as_uri().encode()):
            fingerprint.update(len(token).to_bytes(8, "big") + token)
        fingerprint.update(path.read_bytes())
        writer.published[name] = (fingerprint.hexdigest(), path.absolute().as_uri())

    assert [change["root_id"] for change in writer.sync([tmp_path])] == ["talk.vtt"]
    assert writer.sync([tmp_path]) == []


def test_markdown_heading_sections(tmp_path: Path) -> None:
    from fyrr_connectors.validate import MAX_METADATA_VALUE_BYTES

    giant = "ž" * 600
    (tmp_path / "guide.md").write_text(
        "Intro before headings.\n\n"
        "  # First Heading\n"
        "Alpha text.\n\n"
        "```python\n"
        "# comment inside code\n"
        "## also not a heading\n"
        "```\n\n"
        "~~~\n"
        "# comment in tilde fence\n"
        "~~~\n\n"
        "## Žluťoučký kůň ##\n"
        "Czech body.\n\n"
        "## C#\n"
        "Sharp.\n\n"
        f"### {giant}\n"
        "Tail.\n",
        encoding="utf-8",
    )
    (tmp_path / "frontmatter.MARKDOWN").write_text(
        "---\nsummary: |\n  ---\n# yaml comment is not a heading\n"
        "title: Note\n---\n\n## Details\nInside details.\n",
        encoding="utf-8",
    )
    (tmp_path / "no_headings.md").write_text("Just a paragraph.\nSecond line.\n", encoding="utf-8")
    (tmp_path / "steps.md").write_text("# Start\nOne\n## Finish\nTwo")
    (tmp_path / "empty.md").write_text("   \n", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("# One\nBody\n## Two\nMore\n", encoding="utf-8")

    changes = {c["root_id"]: c for c in Writer().sync([tmp_path], markdown_sections=True)}

    guide_sections = changes["guide.md"]["sections"]
    assert len(guide_sections) == 5
    assert guide_sections[0] == {"text": "Intro before headings."}
    assert guide_sections[1]["location"] == {
        "kind": "heading",
        "label": "First Heading",
        "index": 1,
    }
    assert "# comment inside code" in guide_sections[1]["text"]
    assert "# comment in tilde fence" in guide_sections[1]["text"]
    assert guide_sections[2] == {
        "text": "## Žluťoučký kůň ##\nCzech body.",
        "location": {"kind": "heading", "label": "Žluťoučký kůň", "index": 2},
    }
    assert guide_sections[3] == {
        "text": "## C#\nSharp.",
        "location": {"kind": "heading", "label": "C#", "index": 3},
    }
    giant_label = guide_sections[4]["location"]["label"]
    assert guide_sections[4]["location"]["kind"] == "heading"
    assert guide_sections[4]["location"]["index"] == 4
    assert len(giant_label.encode("utf-8")) <= MAX_METADATA_VALUE_BYTES
    assert giant_label == "ž" * (MAX_METADATA_VALUE_BYTES // 2)

    fm_sections = changes["frontmatter.MARKDOWN"]["sections"]
    assert len(fm_sections) == 2
    assert "location" not in fm_sections[0]
    assert "# yaml comment is not a heading" in fm_sections[0]["text"]
    assert fm_sections[1] == {
        "text": "## Details\nInside details.",
        "location": {"kind": "heading", "label": "Details", "index": 1},
    }

    assert changes["no_headings.md"]["sections"] == [{"text": "Just a paragraph.\nSecond line.\n"}]
    assert "empty.md" not in changes
    assert changes["notes.txt"]["sections"] == [{"text": "# One\nBody\n## Two\nMore\n"}]

    named = {
        c["root_id"]: c for c in Writer().sync([tmp_path], metadata=True, markdown_sections=True)
    }
    assert named["guide.md"]["sections"] == [
        {"text": "guide\n\nIntro before headings."},
        *guide_sections[1:],
    ]
    first, second = changes["steps.md"]["sections"]
    assert named["steps.md"]["sections"] == [{**first, "text": "steps\n\n# Start\nOne"}, second]
    assert (
        named["steps.md"]["metadata"]["source_uri"] == changes["steps.md"]["metadata"]["source_uri"]
    )
    assert "empty.md" not in named


def test_html_sections_and_replacements(tmp_path, monkeypatch, subtests) -> None:
    import sys

    path = tmp_path / "Field guide.HTML"
    writer = Writer()
    path.write_text("<script>old</script>")
    # The published file used the ordinary UTF-8 revision, even for script-only text.
    _publish_v1(writer, path)
    assert not writer.sync([tmp_path], metadata=True)
    assert writer.listing([tmp_path]) == [path.name]

    path.write_text(
        "<head> <title>noise</title><style>noise</style></head>"
        "<nav>noise</nav><!--noise--><p>Úvod &amp; text</p>"
        "<H1>Žluťoučký <b>k&#x16f;ň</b></H1><script>noise</script>"
        "<p>Malý <i>kůň</i><br>東京</p><noscript><h2>noise</h2></noscript>"
        "<div hidden>noise</div><template>noise</template>"
        + "<span>" * 2000
        + "Konec"
        + "</span>" * 2000
        + "<h6>Dodatek<p>Missing end tags"
    )
    [row] = writer.sync([tmp_path])
    assert row["readers"] == ["grp:a"]
    assert row["sections"] == [
        {"text": "Úvod & text"},
        {
            "text": "Žluťoučký kůň\n\nMalý kůň\n東京\nKonec",
            "location": {"kind": "heading", "index": 1, "label": "Žluťoučký kůň"},
        },
        {
            "text": "Dodatek\n\nMissing end tags",
            "location": {"kind": "heading", "index": 2, "label": "Dodatek"},
        },
    ]
    writer.commit()
    # Each replacement must preserve the visible body even with optional end tags.
    for markup, expected in (
        ("<head><title>Page</title><span>Úvod</span>", "Úvod"),
        (
            "<head><title>Page</title><a href=x>Release notes</a> and <b>all text</b>",
            "Release notes and all text",
        ),
        ("<head> <style>noise</style><script>noise</script>Čtení", "Čtení"),
        ("<p hidden>noise<p>Visible</p>", "Visible"),
        ("<p hidden><template><div>noise</div></template><p>Visible</p>", "Visible"),
        ("<p style='display:none'>noise<div>Visible block</div>", "Visible block"),
        ("<p hidden>note<dialog open>Visible</dialog><hr>", "Visible"),
        ("<p hidden>note<center>Visible</center>", "Visible"),
        ("<div><p hidden>note</div>Visible<footer>f</footer>", "Visible"),
        ('<object data="fallback.png" type="image/png"><p hidden>note</object>Visible', "Visible"),
        ("<div hidden><p>note</div>Visible", "Visible"),
        ("<ul><li><p hidden>note<li>Visible</ul><footer>f</footer>", "Visible"),
        ("<ul><li><p hidden>note</ul>Visible", "Visible"),
        ("<dl><dt><p hidden>note<dd>A<dt>B</dl>", "A\nB"),
        ("<table><tr><td><p hidden>note<td>A<tr><td>B</table><p>more", "A\nB\nmore"),
        ("<table><colgroup><col><tr><td><p hidden>note</table>Visible", "Visible"),
        ("<table><caption>Prices<tr><td>A<p hidden>note</table>Visible", "Prices\nA\nVisible"),
        ("<table><thead><tr><th>Name<p hidden>note<tbody><tr><td>Visible</table>", "Name\nVisible"),
        ("<table><thead><tr><th><p hidden>note<tbody><tr><td>Visible</table>", "Visible"),
        ("<table><thead hidden><tr><th><p hidden>note<tbody><tr><td>Visible</table>", "Visible"),
        ("<ul><li><ul><li hidden>note</ul>Visible</li></ul>", "Visible"),
        ("<ul><li>Team <ul><li hidden>note</ul>Visible</li></ul><p>End", "Team\nVisible\nEnd"),
        ("<ul><li hidden>note<li>Visible</ul>", "Visible"),
        ("<li hidden>a<ul><li>note</li></ul>noise</li>Visible", "Visible"),
        ("<div hidden><ul><li>a</ul>noise</div>Visible", "Visible"),
        ("<template><tbody><tr><td>note</template>Visible", "Visible"),
        ("<dl><dt hidden>note<dd>A<dt>B<dd hidden>note</dl>Visible", "A\nB\nVisible"),
        (
            "<table><tr><td><table><tr><td hidden>note</table>Visible</td></tr></table>",
            "Visible",
        ),
        (
            "<table><thead hidden><tr><th>note<tbody><tr hidden><td>note"
            "<tr><th hidden>note<td>Visible<tfoot hidden><tr><td>note</table>",
            "Visible",
        ),
        ("<select><optgroup hidden><option>note<optgroup><option>Visible</select>", "Visible"),
        ("<datalist><option hidden>note<option>Visible</datalist>", "Visible"),
        ("<ruby>A<rt hidden>note<rp>(<rt>B<rp hidden>)</ruby>", "A(B"),
        ("<div><span>Intro<p hidden>note</div>Visible", "Intro\nVisible"),
        ("<my-card><p hidden>note</my-card>noise<p>Visible", "Visible"),
        (
            "<p hidden><svg><foreignObject><dialog open>noise</dialog></foreignObject>"
            "</svg>note</p>Visible",
            "Visible",
        ),
        ("<p hidden>note<button><div>noise</div></button></p>Visible", "Visible"),
        ("<label>Name</label><input><label>Mail</label>", "Name\nMail"),
        (
            "<summary>Refunds</summary>Within <button>Send</button>Today",
            "Refunds\nWithin\nSend\nToday",
        ),
        ("<select><option>One<option>Two</select>", "One\nTwo"),
    ):
        with subtests.test(markup=markup):
            path.write_text("<!doctype html><html lang=en>" + markup + "</html>")
            [row] = writer.sync([tmp_path])
            writer.pending.clear()
            assert row["op"] == "upsert" and row["sections"] == [{"text": expected}]
    for markup, label, expected in (
        ("<h2><div>Uninstall</div></h2>Steps", "Uninstall", "Uninstall\n\nSteps"),
        ("<h1>New guide</h1><p hidden>note", "New guide", "New guide"),
        ("<h1>Menu</h1><ul><li hidden>note", "Menu", "Menu"),
    ):
        with subtests.test(heading=label):
            path.write_text(markup)
            [row] = writer.sync([tmp_path])
            writer.pending.clear()
            assert row["sections"] == [
                {
                    "text": expected,
                    "location": {"kind": "heading", "index": 0, "label": label},
                }
            ]
    for data in (
        b"<p>partial<script>noise",
        b"Visible<li hidden><div hidden>note",
        b"\xff",
        b"\0",
        b"x" * 65537,
        b"<h1>a" * 10_001,
    ):
        with subtests.test(size=len(data)):
            path.write_bytes(data)
            [row] = writer.sync([tmp_path])
            assert row["sections"] == [{"text": "\0"}]
            writer.pending.clear()  # A refused edit leaves the published revision in place.
    path.write_text("<script>noise</script><style>noise</style><!--noise--><p> </p>")
    with monkeypatch.context() as patch:
        patch.setattr(sys, "executable", "/bin/false")
        with pytest.raises(ValueError, match="document_worker_failed"):
            writer.sync([tmp_path])
    files = writer.connector([tmp_path])
    [batch] = files.content(None)
    [change] = rows_to_json(batch.changes)
    assert change["op"] == "delete" and files._without_text() == 1


@pytest.mark.parametrize("heading", ["", "Čtení", "中" * 6000])
def test_html_record_budget(tmp_path, heading) -> None:
    from fyrr_connectors.validate import MAX_METADATA_VALUE_BYTES

    body = "🦊" * 4500
    title = f"<h3>{heading}</h3>" if heading else ""
    (tmp_path / "Příručka.htm").write_text("\ufeff \n  " + title + body)
    [row] = Writer().sync([tmp_path], metadata=True)
    sections = row["sections"]
    assert all(len(s["text"].encode()) <= 16_384 for s in sections)
    assert sections[0]["text"].startswith("Příručka\n\n")
    label = heading.encode()[:MAX_METADATA_VALUE_BYTES].decode(errors="ignore")
    repeated = label + "\n\n" if label else ""
    for index, section in enumerate(sections):
        if heading:
            suffix = f" (part {index + 1})" if index else ""
            name = heading.encode()[: MAX_METADATA_VALUE_BYTES - len(suffix)].decode(
                errors="ignore"
            )
            assert section["location"] == {"kind": "heading", "index": 0, "label": name + suffix}
        if index:
            assert section["text"].startswith(repeated)
    assert (
        sections[0]["text"] + "".join(s["text"].removeprefix(repeated) for s in sections[1:])
        == "Příručka\n\n" + (heading + "\n\n" if heading else "") + body
    )


def test_document_locations_survive_record_boundaries_and_upgrades(tmp_path) -> None:
    from documents import PAGE_ONE, pdf, word

    writer = Writer()
    path = tmp_path / "Field guide.pdf"
    path.write_bytes(pdf("Welcome", "", "Orchid telemetry"))
    # The previous SDK hashed the file, URI and readers, without its layout.
    digest = hashlib.sha256(b"documents-v1\0")
    for value in (b"grp:a", path.as_uri().encode()):
        digest.update(len(value).to_bytes(8, "big") + value)
    digest.update(path.read_bytes())
    writer.published[path.name] = (digest.hexdigest(), path.as_uri())
    assert not writer.sync([tmp_path], include_documents=True)

    path.write_bytes(pdf("Welcome", "", "Orchid telemetry updated"))
    heading = "Výroba 東京"
    body = "中" * 5500 + "🦊"
    docx = tmp_path / "Příručka.DOCX"
    docx.write_bytes(word("Intro", (heading, body), (heading, "End"), ("中" * 342, "尾")))
    changes = writer.sync([tmp_path], include_documents=True)
    assert all(row["readers"] == ["grp:a"] for row in changes)
    sections = {row["root_id"]: row["sections"] for row in changes}
    assert sections[path.name] == [
        {"text": "[Page 1]\nWelcome", "location": PAGE_ONE},
        {
            "text": "[Page 3]\nOrchid telemetry updated",
            "location": {"kind": "page", "label": "Page 3", "index": 3},
        },
    ]
    intro, first, continued, last, outlined = sections[docx.name]
    assert outlined["location"] == {"kind": "heading", "index": 3, "label": "中" * 341}
    assert outlined["text"] == "中" * 342 + "\n\n尾"
    assert intro == {"text": "Intro"}
    assert first["location"] == {"kind": "heading", "index": 1, "label": heading}
    assert continued["location"] != first["location"]
    assert continued["location"]["index"] == 1
    assert last == {
        "text": heading + "\n\nEnd",
        "location": {"kind": "heading", "index": 2, "label": heading},
    }
    assert all(len(s["text"].encode()) <= 16_384 for s in sections[docx.name])
    assert continued["text"].startswith(heading + "\n\n")
    assert (
        first["text"] + continued["text"].removeprefix(heading + "\n\n") == heading + "\n\n" + body
    )
    assert not writer.sync([tmp_path], include_documents=True)

    writer.commit()
    docx.write_bytes(word("\ufeff", ("Revenue", "Still searchable")))
    [replacement] = writer.sync([tmp_path], include_documents=True)
    assert replacement["op"] == "upsert"
    assert replacement["sections"][-1]["text"] == "Revenue\n\nStill searchable"
    docx.write_bytes(word("\ufeff", ("Revenue", "a" * 17_000)))
    [named] = Writer().sync([tmp_path], include=["*.DOCX"], include_documents=True, metadata=True)
    first, second = named["sections"]
    assert first["text"].startswith("Příručka\n\nRevenue\n\n")
    assert len(first["text"].encode()) == 16_384
    assert second["text"].startswith("Revenue\n\n")
    docx.write_bytes(word("\ufeff  "))
    [empty] = writer.sync([tmp_path], include_documents=True)
    assert empty["op"] == "delete"

    # A name prepended later must not push the page label into a different record.
    text = "a" * 16_380
    path.write_bytes(pdf(text))
    [named] = Writer().sync([tmp_path], include=["*.pdf"], include_documents=True, metadata=True)
    first, second = named["sections"]
    assert len(first["text"].encode()) == 16_384
    assert first["location"] == PAGE_ONE
    assert second["location"]["index"] == 1 and second["text"].startswith("[Page 1]\n")
    assert first["text"] + second["text"].removeprefix("[Page 1]\n") == (
        "Field guide\n\n[Page 1]\n" + text
    )


@pytest.mark.parametrize("sheet", ["inherit", "malformed", "dtd", "bad_crc"])
def test_docx_heading_styles(tmp_path, sheet) -> None:
    from documents import word_xml

    def paragraph(style):
        return f'<w:p><w:pPr><w:pStyle w:val="{style}"/></w:pPr><w:r><w:t>{style}</w:t></w:r></w:p>'

    styles = (
        '<w:style w:styleId="Heading1"><w:basedOn w:val="Normal"/></w:style>'
        '<w:style w:styleId="Appendix"><w:basedOn w:val="Chapter"/></w:style>'
        '<w:style w:styleId="Chapter"><w:basedOn w:val="Heading1"/></w:style>'
        '<w:style w:styleId="Body"><w:basedOn w:val="Chapter"/>'
        '<w:pPr><w:outlineLvl w:val="9"/></w:pPr></w:style>'
        '<w:style w:styleId="Cycle"><w:basedOn w:val="Other"/></w:style>'
        '<w:style w:styleId="Other"><w:basedOn w:val="Cycle"/></w:style>'
    )
    body = "".join(map(paragraph, ("Heading1", "Appendix", "Body", "Cycle")))
    doc = word_xml(
        body,
        "<broken>" if sheet == "malformed" else styles,
        doctype="<!DOCTYPE w:styles>" if sheet == "dtd" else "",
    )
    if sheet == "bad_crc":
        from io import BytesIO
        from zipfile import ZipFile

        with ZipFile(BytesIO(doc)) as archive:
            crc = archive.getinfo("word/styles.xml").CRC.to_bytes(4, "little")
        doc = doc.replace(crc, bytes(4))
    (tmp_path / "Template.docx").write_bytes(doc)
    [change] = Writer().sync([tmp_path], include_documents=True)
    sections = change["sections"]
    assert sections[0].get("location") == {"kind": "heading", "index": 0, "label": "Heading1"}
    if sheet == "inherit":
        assert len(sections) == 2
        assert sections[1] == {
            "location": {"kind": "heading", "index": 1, "label": "Appendix"},
            "text": "Appendix\n\nBody\n\nCycle",
        }
    else:
        assert len(sections) == 1
        assert sections[0]["text"] == "Heading1\n\nAppendix\n\nBody\n\nCycle"


def test_binary_extraction_is_opt_in_and_bounded(tmp_path, monkeypatch) -> None:
    import sys

    from documents import pdf, word

    writer = Writer()
    (tmp_path / "plain.txt").write_text("Notes")
    (tmp_path / "manual.pdf").write_bytes(pdf())
    (tmp_path / "scan.pdf").write_bytes(pdf(scan=True))
    files = writer.connector([tmp_path], include_documents=True)
    [batch] = files.content(None)
    assert sorted(row["root_id"] for row in rows_to_json(batch.changes)) == [
        "manual.pdf",
        "plain.txt",
    ]
    assert files._without_text() == 1
    (tmp_path / "scan.pdf").unlink()
    (tmp_path / "input.DOCX").write_bytes(word("Žluťoučký 🦊"))
    (tmp_path / "invalid.docx").write_bytes(b"bad")
    (tmp_path / "invalid.pdf").write_bytes(b"%PDF-1.7")
    (tmp_path / "encrypted.pdf").write_bytes(pdf(encrypted=True))
    (tmp_path / "large.docx").write_bytes(word("中" * (LIMITS.document_max_bytes // 3 + 1)))
    writer.sync([tmp_path])
    writer.commit()
    changes = writer.sync([tmp_path], include_documents=True)
    by_name = {
        row["metadata"]["source_uri"].split("/")[-1]: row["sections"][0]["text"] for row in changes
    }
    assert by_name == {
        "input.DOCX": "Žluťoučký 🦊",
        "manual.pdf": "[Page 1]\nDocument number 42",
        "invalid.pdf": "\0",
        "encrypted.pdf": "\0",
        "invalid.docx": "\0",
        "large.docx": "\0",
    }
    assert not writer.sync([tmp_path], include_documents=True)
    writer.commit()

    (tmp_path / "manual.pdf").write_bytes(pdf(scan=True))
    (tmp_path / "input.DOCX").write_bytes(word("  "))
    (tmp_path / "plain.txt").write_bytes(b"")
    (tmp_path / "first úvod.txt").write_text("Příliš žluťoučký kůň")
    # A parser that cannot start must not turn a replacement into a delete or quarantine.
    with monkeypatch.context() as patch:
        patch.setattr(sys, "executable", "/bin/false")
        with pytest.raises(ValueError, match="document_worker_failed"):
            writer.sync([tmp_path], include_documents=True)
    assert list(writer.pending) == ["first úvod.txt"]
    changes = writer.sync([tmp_path], include_documents=True)
    emptied = ["input.DOCX", "manual.pdf", "plain.txt"]
    assert sorted((row["root_id"], row["op"]) for row in changes) == [
        (root, "delete") for root in emptied
    ]
    assert not writer.sync([tmp_path], include_documents=True)
    assert writer.commit().keys().isdisjoint(emptied)


def test_kernel_read_requires_the_published_file_and_configured_uid(monkeypatch, tmp_path) -> None:
    import sys

    from fyrr_connectors import testkit

    with monkeypatch.context() as patch:
        patch.setattr(sys, "platform", "unsupported")
        with pytest.raises(ValueError, match="local_permissions_require_linux"):
            testkit.run_sync(
                "local-files",
                "permissions",
                permissions="sync",
                settings={"profiles": [{"username": "alice", "uid": 1001}]},
                scope={"paths": [str(tmp_path)]},
            )
    if sys.platform not in ("linux", "darwin"):
        return
    import os
    import pwd
    import tempfile

    from documents import pdf, word

    from fyrr_connectors import _local_probe
    from fyrr_connectors.config import ConfigError

    # Exercise an actual kernel open. Root CI runners drop to nobody in the probe.
    account = pwd.getpwuid(os.geteuid()) if os.geteuid() else pwd.getpwnam("nobody")
    profile = {"username": account.pw_name, "uid": account.pw_uid}
    settings = {"profiles": [profile], "metadata": True, "markdown_sections": True}
    with pytest.raises(ConfigError, match="duplicate user ID"):
        LocalFilesSettings.parse({"profiles": [profile, profile]})
    with tempfile.TemporaryDirectory(dir="/tmp") as name:
        parent = Path(name).resolve()
        parent.chmod(0o755)
        base = parent / "notes"
        base.mkdir()
        base.chmod(0o755)
        file = base / "Žluťoučký %.md"
        file.write_text("# Notes\nFirst revision")
        file.chmod(0o644)
        file = next(base.iterdir())  # Use the spelling returned by the file system.
        (base / "invalid.txt").write_bytes(b"\xff")
        scope = {"paths": [str(base)]}

        def run(kind, readers=()):
            result = testkit.run_sync(
                "local-files",
                kind,
                settings=settings,
                scope=scope,
                source_id="files",
                permissions="sync",
                readers=readers,
                limits=LIMITS,
            )
            return result.documents[0]["body"]

        user = f"local-files:files:{account.pw_uid}:{account.pw_name}"
        assert run("members")["users"] == [{"id": user, "active": True}]
        changes = run("content", readers=("grp:ignored",))["changes"]
        assert all(
            not c["readers"] and c["permission_revision"] == "fyrr:require-proof:v1"
            for c in changes
        )

        def grants(limits=LIMITS):
            pages = iter([[(c["root_id"], c["source_revision"]) for c in changes]])
            connector = LocalFiles(
                SourceContext(
                    source_id="files",
                    permissions="sync",
                    readers=("grp:ignored",),
                    settings=LocalFilesSettings.parse(settings),
                    scope=LocalFilesScope.parse(scope),
                    limits=limits,
                    next_revisions=lambda: next(pages, []),
                )
            )
            return {
                d.root_id: (d.readers, d.permission_revision)
                for part in connector.permissions(None)
                for d in part.documents
            }

        file_rev = next(c["source_revision"] for c in changes if c["root_id"] == file.name)
        first_grants = grants()
        assert first_grants[file.name][0] == ("usr:" + user,)
        assert first_grants[file.name][1].startswith(f"fyrr:proof:v1:{file_rev}:")
        assert first_grants["invalid.txt"][0] == ()
        with monkeypatch.context() as patch:
            patch.setattr(sys, "platform", "darwin")
            assert grants() == first_grants
        # CPython rejects too many supplementary groups before it starts a
        # subprocess. The next account must still get its own kernel check.
        with monkeypatch.context() as patch:
            other = pwd.struct_passwd(("crowded", "x", account.pw_uid + 1, *account[3:]))
            extra = {"username": other.pw_name, "uid": other.pw_uid}
            groups = os.getgrouplist(account.pw_name, account.pw_gid)
            patch.setitem(settings, "profiles", [extra, profile])
            patch.setattr(pwd, "getpwnam", lambda name: other if name == "crowded" else account)
            patch.setattr(
                os, "getgrouplist", lambda name, gid: [gid] * 65537 if name == "crowded" else groups
            )
            assert grants() == first_grants
        # A permissions sync before the content upgrade must still prove the published v1.
        legacy, _, _ = _local_probe.read(file, LIMITS.document_max_bytes, False, True, True)
        assert legacy != file_rev
        with monkeypatch.context() as patch:
            row = next(c for c in changes if c["root_id"] == file.name)
            patch.setitem(row, "source_revision", legacy)
            readers, proof = grants()[file.name]
            assert readers == ("usr:" + user,)
            assert proof.startswith(f"fyrr:proof:v1:{legacy}:")
        # A larger budget alone does not change the published file or its proof.
        assert grants(testkit.DEFAULT_LIMITS) == first_grants
        none = {file.name: (), "invalid.txt": ()}
        # Account probes start at / and require read permission on every ancestor.
        parent.chmod(0o311)
        try:
            assert {k: v[0] for k, v in grants().items()} == none
        finally:
            parent.chmod(0o755)
        with monkeypatch.context() as patch:
            script = tmp_path / "probe.py"
            patch.setattr(_local_probe, "__file__", str(script))
            script.write_text(r'import sys; sys.stdout.buffer.write(b"\xff\n")')
            assert {k: v[0] for k, v in grants().items()} == none
            # A probe must not be able to write more than one SHA-256 line per file.
            script.write_text(f"import os; os.ftruncate(1, 66); print('{file_rev}')")
            assert {k: v[0] for k, v in grants().items()} == none
        # A reassigned name must fail even when the probe already runs as the old UID.
        reassigned = pwd.struct_passwd((*account[:2], account.pw_uid + 1, *account[3:]))
        with monkeypatch.context() as patch:
            patch.setattr(pwd, "getpwnam", lambda name: reassigned)
            assert {k: v[0] for k, v in grants().items()} == none
        file.chmod(0)
        assert {k: v[0] for k, v in grants().items()} == none
        file.chmod(0o644)
        file.write_text("# Notes\nSecond revision")
        assert {k: v[0] for k, v in grants().items()} == none
        file.unlink()
        assert {k: v[0] for k, v in grants().items()} == none
        scope["include_documents"] = True
        names = ["office.docx"]
        if sys.platform == "linux":  # APFS requires valid UTF-8.
            names.append(os.fsdecode(b"caf\xe9.docx"))
        for name in names:
            doc = base / name
            doc.write_bytes(word("First edition", ("Příloha", "Details")))
            doc.chmod(0o644)
            changes = run("content")["changes"]
            [row] = [c for c in changes if c["metadata"]["source_uri"] == doc.as_uri()]
            root = row["root_id"]
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            assert len(row["sections"]) == 2 and all("readers" not in s for s in row["sections"])
            assert grants()[root][0] == ("usr:" + user,)
            doc.write_bytes(b"broken")
            assert grants()[root][0] == ()

        # The old SDK published flat text just below the limit. Labels alone
        # put the new layout over it. Only the exact old bytes may prove access.
        settings["metadata"] = False
        changes = []
        for filename, data in (
            ("manual.htm", b"<h2>Chapter</h2>" + b"x" * 65_514),
            ("manual.pdf", pdf("x" * 65_524)),
            ("manual.docx", word("", ("Chapter", "x" * 65_515))),
        ):
            doc = base / filename
            doc.write_bytes(data)
            doc.chmod(0o644)
            revision, raw, _ = _local_probe.read(
                doc, LIMITS.document_max_bytes, not filename.endswith(".htm"), False, True
            )
            assert raw is not None
            changes.append({"root_id": filename, "source_revision": revision})
        expected = {c["root_id"]: ("usr:" + user,) for c in changes}
        fresh = {c["root_id"]: c["sections"] for c in run("content")["changes"]}
        for filename in expected:
            assert fresh[filename] == [{"text": "\0"}]
        assert {k: v[0] for k, v in grants().items()} == expected
        doc.write_bytes(word("", ("Edited", "x" * 65_516)))
        expected["manual.docx"] = ()
        (base / "manual.htm").chmod(0)
        expected["manual.htm"] = ()
        assert {k: v[0] for k, v in grants().items()} == expected

        # Markup may fit the input limit but overflow a batch with the row metadata.
        # The published text still fits, so the profile must be able to prove it.
        scope["include"] = ["*.html"]
        page = base / " short.html"  # A leading space gives the file a hashed root ID.
        page.write_bytes(b"<script>" + b"x" * 65_500 + b"</script><h1>Title</h1>")
        page.chmod(0o644)
        changes = run("content")["changes"]
        assert changes[0]["sections"][0]["text"] == "Title"
        tight = Limits(max_rows=256, document_max_bytes=65_536, max_bytes=65_537)
        assert grants(tight)[changes[0]["root_id"]][0] == ("usr:" + user,)
