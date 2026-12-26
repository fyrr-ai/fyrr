"""Quarantine one file without accepting a failed scan as evidence of deletion."""

from collections.abc import Callable, Iterator
from dataclasses import replace
from uuid import uuid4

from ._item_scan import ItemError
from ._snapshot import File, SyncedSnapshot
from .arrow import Upsert, document_changes
from .connector import ContentBatch, ContentBatcher, ScopeT, SettingsT
from .validate import MAX_CURSOR_BYTES

# A UUID takes 32 bytes and each hex stamp adds 65 with its separator.
_MAX_RETRIES = (MAX_CURSOR_BYTES - 32) // 65


class BlockedFile(File):
    """Keep the identity, with no request path or download available to any account."""

    def __init__(self, root: str, kind: str, error: ItemError):
        super().__init__(root, kind, root, "", version=str(error), size=None, read=bytes)
        self.error = error


class FileScan(SyncedSnapshot[SettingsT, ScopeT]):
    # Only classify responses from an individual download, never from a listing.
    _item_statuses = frozenset({206, 301, 302, 303, 307, 308, 403, 404, 409, 410, 412, 416, 423})
    _item_errors: tuple[type[Exception], ...] = (ItemError,)

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        # New and changed files already differ from the published revisions.
        pending = (cursor or "").partition(":")[2]
        self._defer = pending.endswith(":defer") and not self.context.full
        self._retry = set(pending.removesuffix(":defer").split(",")) if pending else set()
        self._failed: set[str] = set()

        def save(stamps: set[str]) -> str:
            return uuid4().hex + (":" + ",".join(sorted(stamps)) if stamps else "")

        saved = None if self._defer else self._retry.copy()
        try:
            for batch in super().content(None):
                saved = self._retry | self._failed
                yield replace(batch, cursor=save(saved)) if saved else batch
        except Exception:
            # An interrupted retry must leave room for new files on the next
            # pass. Access scans still need every pending stamp during it.
            remaining = self._retry | self._failed
            if pending and remaining and not self._defer and not self.context.full:
                end = save(remaining) + ":defer"
                yield ContentBatch(changes=document_changes([]), cursor=end)
            raise
        # Only a complete walk can retire stamps for files no longer listed.
        if saved != self._failed:
            yield ContentBatch(changes=document_changes([]), cursor=save(self._failed))

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        yield from self._changes(lambda: known, seen, listing=False, indexed_only=False)

    def _walk(self, revisions: Callable[[], dict[str, str]], *, indexed_only: bool) -> set[str]:
        roots: set[str] = set()
        for change in self._changes(revisions, roots, listing=True, indexed_only=indexed_only):
            revisions()[change.root_id] = change.source_revision
        return roots

    def _changes(self, revisions, seen, *, listing: bool, indexed_only: bool) -> Iterator[Upsert]:
        readable = False
        skipped: tuple[str, str] | None = None
        failure: Exception | None = None
        batcher = ContentBatcher(self.context.limits)
        retries: set[str] = getattr(self, "_retry", set())
        errors: tuple[type[Exception], ...] = (ValueError, *self._item_errors)
        for doc in self._scan(seen):
            assert isinstance(doc, File)
            known = revisions()
            # Reconcile needs proof of readability only when there are
            # indexed roots it could delete. Once proved, skip new files.
            if indexed_only and (readable or not known) and doc.root_id not in known:
                continue
            stamp = known[doc.root_id].partition(":")[2] if self._unchanged(doc, known) else ""
            if stamp and (
                listing or self._defer or (not self.context.full and stamp not in retries)
            ):
                # Deletion confirmation can find a file the first walk never tried.
                if stamp in retries:
                    retries.remove(stamp)
                    self._failed.add(stamp)
                readable = True
                continue
            if (
                not listing
                and not self.context.full
                and doc.size == 0
                and doc.root_id not in known
                and doc.title.lower().endswith((".txt", ".md"))
            ):
                if skipped is None:
                    skipped = doc.root_id, doc.version
                seen.remove(doc.root_id)
                continue
            try:
                change = self._document_change(doc)
            except errors as error:
                item_error = isinstance(error, self._item_errors) or (
                    isinstance(error, ValueError)
                    and getattr(error, "status", 0) in self._item_statuses
                )
                if not item_error or getattr(error, "transient", False):
                    raise
                failure = error.with_traceback(None)
                change = self._document_change(replace(doc, size=None))
            retries.discard(stamp)
            if change is None:
                readable = True
                seen.remove(doc.root_id)
                if stamp:
                    # The second walk must confirm blank text under the same stamp.
                    known[doc.root_id] = ""
                continue
            changed = known.get(doc.root_id) != change.source_revision
            if not readable or (stamp and changed):
                accepted = change.sections[0].text != "\0"
                if accepted:
                    row = batcher.encode(change)
                    accepted = not batcher.oversized(row) and self._fits_preparation(row, known)
                if accepted:
                    readable = True
                else:
                    if stamp and len(retries) + len(self._failed) < _MAX_RETRIES:
                        self._failed.add(stamp)
                    if isinstance(doc, BlockedFile):
                        failure = doc.error
                    elif failure is None:
                        failure = ValueError("no_readable_items")
            if changed:
                yield change
        if not failure or readable:
            return
        if skipped is not None:
            # The first walk closed its session. Read the first skipped file
            # in a live session only if it still names the same empty version.
            root, version = skipped
            for doc in self._scan(set()):
                if doc.root_id == root:
                    assert isinstance(doc, File)
                    if doc.size == 0 and doc.version == version and self._readable(doc):
                        return
                    break
        raise failure
