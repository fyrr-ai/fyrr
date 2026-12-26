"""Quarantine one file without accepting a failed scan as evidence of deletion."""

from collections.abc import Callable, Iterator
from dataclasses import replace

from ._item_scan import ItemError
from ._snapshot import File, SyncedSnapshot
from .arrow import Upsert
from .connector import ContentBatcher, ScopeT, SettingsT

# Only classify responses from an individual download, never from a listing.
_ITEM_STATUSES = {206, 301, 302, 303, 307, 308, 404, 409, 410, 412, 416, 423}


class BlockedFile(File):
    """Keep the identity, with no request path or download available to any account."""

    def __init__(self, root: str, kind: str, error: ItemError):
        super().__init__(root, kind, root, "", version=str(error), size=None, read=bytes)
        self.error = error


class FileScan(SyncedSnapshot[SettingsT, ScopeT]):
    _item_errors: tuple[type[Exception], ...] = (ItemError,)

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        yield from self._changes(lambda: known, seen, listing=False, indexed_only=False)

    def _walk(self, revisions: Callable[[], dict[str, str]], *, indexed_only: bool) -> set[str]:
        roots: set[str] = set()
        for change in self._changes(revisions, roots, listing=True, indexed_only=indexed_only):
            revisions()[change.root_id] = change.source_revision
        return roots

    def _changes(self, revisions, seen, *, listing: bool, indexed_only: bool) -> Iterator[Upsert]:
        readable = False
        failure: Exception | None = None
        batcher = ContentBatcher(self.context.limits)
        errors: tuple[type[Exception], ...] = (ValueError, *self._item_errors)
        for doc in self._scan(seen):
            assert isinstance(doc, File)
            known = revisions()
            if indexed_only and doc.root_id not in known:
                continue
            if (listing or not self.context.full) and self._unchanged(doc, known):
                readable = True
                continue
            if (
                not listing
                and not self.context.full
                and doc.size == 0
                and doc.root_id not in known
                and doc.title.lower().endswith((".txt", ".md"))
            ):
                seen.remove(doc.root_id)
                continue
            try:
                change = self._document_change(doc)
            except errors as error:
                if (
                    not isinstance(error, self._item_errors)
                    and getattr(error, "status", 0) not in _ITEM_STATUSES
                ):
                    raise
                failure = error.with_traceback(None)
                change = self._document_change(replace(doc, size=None))
            if change is None:
                seen.remove(doc.root_id)
                continue
            if not readable:
                if isinstance(doc, BlockedFile):
                    failure = doc.error
                if change.sections[0].text != "\0":
                    row = batcher.encode(change)
                    readable = not batcher.oversized(row) and self._fits_preparation(row, known)
                if not readable and failure is None:
                    failure = ValueError("no_readable_items")
            if known.get(doc.root_id) != change.source_revision:
                yield change
        if failure and not readable:
            raise failure
