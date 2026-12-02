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

    def sync(self, paths: list[Path]) -> None:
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
        for batch in connector.content(None):
            for change in rows_to_json(batch.changes):
                if change["op"] == "delete":
                    self.pending[change["root_id"]] = None
                else:
                    uri = change["metadata"]["source_uri"]
                    self.pending[change["root_id"]] = (change["source_revision"], uri)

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
    writer.sync([b, a])
    writer.sync([b, a])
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
