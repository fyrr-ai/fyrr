"""Quarantine one file without accepting a failed scan as evidence of deletion."""

from collections.abc import Callable, Iterator
from dataclasses import replace
from uuid import uuid4

from ._item_scan import ItemError
from ._snapshot import File, SyncedSnapshot
from .arrow import Upsert, document_changes
from .connector import ContentBatch, ContentBatcher, ScopeT, SettingsT
from .validate import MAX_CURSOR_BYTES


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
        # Only a failed read under the published stamp needs a reminder. Old
        # cursors are plain UUIDs. Until the walk finishes retain unvisited retries.
        sent = (cursor or "").partition(":")[2]
        self._retry_all = self.context.full or sent == "*"
        if sent == "*" and not self.context.full:
            # Consume the full retry before reading. Even a retry that hits the
            # request limit without producing rows must allow incremental progress.
            sent = ""
            cursor = uuid4().hex
            yield ContentBatch(changes=document_changes([]), cursor=cursor)
        self._retry = set(sent.split(",")) if sent else set()
        # A full scan starts without the old cursor. Until it finishes, any
        # unvisited file could have been waiting for a retry.
        if self.context.full:
            self._retry.add("*")
        self._failed: set[str] = set()
        for batch in super().content(cursor):
            sent = self._pending()
            if sent:
                batch = replace(batch, cursor=uuid4().hex + ":" + sent)
            yield batch
        self._retry.clear()
        # Recovery with identical bytes can finish without a single change.
        if sent != (pending := self._pending()):
            end = uuid4().hex + (":" + pending if pending else "")
            yield ContentBatch(changes=document_changes([]), cursor=end)

    def _pending(self) -> str:
        # A UUID takes 32 bytes and each hex stamp adds 65 with its separator.
        # Retry all files if the reminders would overflow the cursor.
        if "*" in self._retry or 32 + 65 * len(self._failed) > MAX_CURSOR_BYTES:
            return "*"
        pending = ",".join(sorted(self._retry | self._failed))
        return pending if 33 + len(pending) <= MAX_CURSOR_BYTES else "*"

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        yield from self._changes(lambda: known, seen, listing=False, indexed_only=False)
        # A missing file may still turn up during deletion confirmation.
        if self._retry and known.keys() <= seen:
            self._retry.clear()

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
            # Even a new file must prove the listing readable before it can
            # justify deleting older roots. Once proved, skip other new files.
            if indexed_only and readable and doc.root_id not in known:
                continue
            stamp = known[doc.root_id].partition(":")[2] if self._unchanged(doc, known) else ""
            if stamp and (listing or (not self._retry_all and stamp not in self._retry)):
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
                if getattr(error, "transient", False) or (
                    not isinstance(error, self._item_errors)
                    and getattr(error, "status", 0) not in self._item_statuses
                ):
                    raise
                failure = error.with_traceback(None)
                change = self._document_change(replace(doc, size=None))
            if change is None:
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
                    if stamp:
                        self._failed.add(stamp)
                    if isinstance(doc, BlockedFile):
                        failure = doc.error
                    elif failure is None:
                        failure = ValueError("no_readable_items")
            if changed:
                yield change
        if failure and not readable:
            raise failure
