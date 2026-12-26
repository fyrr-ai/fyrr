"""Quarantine one file without accepting a failed scan as evidence of deletion."""

import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from itertools import chain
from uuid import uuid4

from ._item_scan import ItemError
from ._snapshot import MAX_KNOWN, File, SyncedSnapshot
from .arrow import Delete, Upsert, document_changes
from .connector import ContentBatch, ContentBatcher, ScopeT, SettingsT, _scan_batches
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
        # Only a failed read under the published stamp needs a reminder. Old
        # cursors are plain UUIDs. Until the walk finishes retain unvisited retries.
        sent = (cursor or "").partition(":")[2]
        self._retry_all = self.context.full or sent == "*"
        self._retry = set(sent.split(",")) if sent else set()
        # A full scan starts without the old cursor. Until it finishes, any
        # unvisited file could have been waiting for a retry.
        if self.context.full:
            self._retry.add("*")
        self._failed: set[str] = set()
        resume = sent == "*" and not self.context.full
        batches = self._resume() if resume else super().content(cursor)
        failure = None
        try:
            for batch in batches:
                sent = self._pending()
                # A partial batch can carry the previous cursor, including spent retries.
                if sent or ":" in batch.cursor:
                    batch = replace(batch, cursor=uuid4().hex + (":" + sent if sent else ""))
                yield batch
        except Exception as error:
            if self.context.full:
                raise
            failure = error
        # Both recovery and a failed retry can change the cursor without a row.
        if sent != (pending := self._pending()):
            end = uuid4().hex + (":" + pending if pending else "")
            yield ContentBatch(changes=document_changes([]), cursor=end)
        if failure is not None:
            raise failure

    def _pending(self) -> str:
        if "*" in self._retry:
            return "*"
        return ",".join(sorted(self._retry | self._failed)[:_MAX_RETRIES])

    def _resume(self) -> Iterator[ContentBatch]:
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        seen: set[str] = set()
        files = self._scan(seen)
        # Consume the full retry only once the listing delivers a file. Even a
        # timeout before the first changed row must allow incremental progress.
        first = next(files, None)
        batcher = ContentBatcher(self.context.limits)
        if first is not None:
            self._retry.clear()
            cursor = uuid4().hex
            yield ContentBatch(changes=document_changes([]), cursor=cursor)
            changes = self._changes(
                lambda: known, seen, listing=False, indexed_only=False, files=chain((first,), files)
            )
            try:
                yield from _scan_batches(self._batches(changes, batcher), batcher, cursor)
            finally:
                self._remember_unvisited(known, seen)
            if self._retry:
                yield ContentBatch(changes=document_changes([]), cursor=uuid4().hex)
        yield from self._batches(self._deletes(known, seen), batcher)

    def _remember_unvisited(self, known: dict[str, str], seen: set[str]) -> None:
        # Actual failed reads have priority over possible retries.
        for root in sorted(known.keys() - seen):
            if len(self._retry) + len(self._failed) >= _MAX_RETRIES:
                break
            stamp = known[root].partition(":")[2]
            if re.fullmatch(r"[a-f0-9]{64}", stamp):
                self._retry.add(stamp)

    def _deletes(self, known: dict[str, str], seen: set[str]) -> Iterator[Delete]:
        for change in super()._deletes(known, seen):
            seen.add(change.root_id)
            yield change
        # A file seen only during confirmation still needs its first-pass read.
        if "*" in self._retry:
            self._retry.clear()
            self._remember_unvisited(known, seen)
        elif self._retry:
            self._retry.intersection_update(
                known[root].partition(":")[2] for root in known.keys() - seen
            )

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

    def _changes(
        self, revisions, seen, *, listing: bool, indexed_only: bool, files=None
    ) -> Iterator[Upsert]:
        readable = False
        failure: Exception | None = None
        batcher = ContentBatcher(self.context.limits)
        for doc in self._scan(seen) if files is None else files:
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
            # Each saved stamp gets one attempt. A per-file failure renews it below.
            if stamp:
                self._retry.discard(stamp)
            try:
                change = self._document_change(doc)
            except Exception as error:
                item_error = isinstance(error, self._item_errors) or (
                    isinstance(error, ValueError)
                    and getattr(error, "status", 0) in self._item_statuses
                )
                if not item_error or getattr(error, "transient", False):
                    # The resumed walk is the first attempt under the lost cursor.
                    # A request limit stops the walk before a download is attempted.
                    if stamp and self._retry_all and str(error) != "invalid_page":
                        self._failed.add(stamp)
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
