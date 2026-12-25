"""Item failures in RSS, Dynamics 365, Coda and Zoom scans."""

from collections.abc import Iterator

from ._snapshot import Document, SyncedSnapshot
from .arrow import Upsert
from .connector import ContentBatcher, ScopeT, SettingsT


class ItemError(ValueError):
    """Only this document is unreadable. The listing itself is still trustworthy."""


class ItemScan(SyncedSnapshot[SettingsT, ScopeT]):
    _skipped: ValueError | None = None
    _failure: ItemError | None = None

    def _items(self) -> Iterator[Document]:
        raise NotImplementedError

    def documents(self) -> Iterator[Document]:
        self._skipped = self._failure = None
        yield from self._items()
        # Finish reading the neighbours, then reject this account's incomplete list.
        if self._skipped:
            raise self._skipped

    def _upserts(self, known: dict[str, str] | None, seen: set[str]) -> Iterator[Upsert]:
        readable = False
        batcher = ContentBatcher(self.context.limits)
        for doc in self._scan(seen):
            # A listing needs only the IDs once one item is readable.
            if known is None and readable:
                continue
            change = self._document_change(doc)
            if not readable and change.sections[0].text != "\0":
                readable = not batcher.oversized(batcher.encode(change))
            if known is not None and known.get(doc.root_id) != change.source_revision:
                yield change
        # Unchanged documents count too. Permission scans still need to complete
        # with no grants when every replacement is in quarantine.
        if not readable and seen:
            raise self._failure or ValueError("no_readable_items")

    def _roots(self, known: dict[str, str]) -> set[str]:
        roots: set[str] = set()
        for _ in self._upserts(None, roots):
            pass
        return roots
