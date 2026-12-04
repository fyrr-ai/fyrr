"""pyarrow is imported only for content: discovery and the other kinds of a
provider host start without it."""

import subprocess
import sys
import textwrap


def test_only_content_imports_pyarrow() -> None:
    code = textwrap.dedent(
        """
        import sys

        import fyrr_connectors
        import fyrr_connectors.host
        from fyrr_connectors import ListingBatch, PrincipalBatch, SourceUser, SyncKind, runtime

        runtime.discover("local-files")
        runtime.encode(
            "s",
            SyncKind.RECONCILE,
            None,
            ListingBatch(
                listing_id="l", part=0, last=True, complete=True, root_ids=["a"], cursor="c"
            ),
        )
        runtime.encode(
            "s",
            SyncKind.MEMBERS,
            None,
            PrincipalBatch(
                snapshot_id="s",
                part=0,
                last=True,
                users=[SourceUser(id="u", active=True)],
                groups=[],
                cursor="c",
            ),
        )
        assert "pyarrow" not in sys.modules, "pyarrow before content"

        from fyrr_connectors import DOCUMENT_CHANGES_SCHEMA, ContentBatch, document_changes

        header, rows = runtime.encode(
            "s", SyncKind.CONTENT, None, ContentBatch(changes=document_changes([]), cursor="c")
        )
        assert rows is not None and rows.schema.equals(DOCUMENT_CHANGES_SCHEMA)
        assert fyrr_connectors.DOCUMENT_CHANGES_SCHEMA is DOCUMENT_CHANGES_SCHEMA
        assert "pyarrow" in sys.modules
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
