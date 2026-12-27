"""Quarantine one file without accepting a failed scan as evidence of deletion."""

import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from itertools import islice
from uuid import uuid4

from ._files import TEXT
from ._item_scan import ItemError
from ._snapshot import File, SyncedSnapshot
from .arrow import Upsert, document_changes
from .connector import ContentBatch, ContentBatcher, ScopeT, SettingsT
from .validate import MAX_CURSOR_BYTES

# Reserve space for the UUID, overflow marker and one deferred pass.
_MAX_RETRIES = (MAX_CURSOR_BYTES - 32 - len(",*:defer")) // 65


class BlockedFile(File):
    """Keep the identity, with no request path or download available to any account."""

    def __init__(self, root: str, kind: str, error: ItemError):
        super().__init__(root, kind, root, "", version=str(error), size=None, read=bytes)
        self.error = error


class FileScan(SyncedSnapshot[SettingsT, ScopeT]):
    # Only classify responses from an individual download, never from a listing.
    _item_statuses = frozenset({206, 301, 302, 303, 307, 308, 403, 404, 409, 410, 412, 416, 423})
    _item_errors: tuple[type[Exception], ...] = (ItemError,)

    def _start_retries(self, pending: str) -> None:
        stamps = pending.split(",")
        self._overflow = next((s for s in stamps if s in ("*", "dbx:*")), "")
        self._retry = {s for s in stamps if re.fullmatch(r"(?:dbx:)?[0-9a-f]{64}", s)}
        self._failed: dict[str, None] = {}
        self._blank_retries: set[str] = set()

    def _retry_list(self, *, complete: bool = False) -> str:
        # Keep new failures in scan order. Earlier retries can still succeed
        # later in the walk, so only bound the list written to this batch.
        stamps = list(islice(self._failed, _MAX_RETRIES))
        if not complete:
            stamps.extend(sorted(self._retry.difference(self._failed)))
        # Only a complete full scan can retire an earlier overflow marker.
        marker = "" if complete and self.context.full else self._overflow
        if len(stamps) > _MAX_RETRIES or len(self._failed) > _MAX_RETRIES:
            marker = "dbx:*" if stamps[0].startswith("dbx:") else "*"
        return ",".join(stamps[:_MAX_RETRIES] + ([marker] if marker else []))

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        pending = (cursor or "").partition(":")[2]
        self._defer = pending.endswith(":defer") and not self.context.full
        self._start_retries(pending.removesuffix(":defer"))
        saved = pending
        # A worker can stop during the first download. Give new files a turn
        # on restart while keeping every pending stamp available to access scans.
        defer = bool(self._retry) and not self._defer and not self.context.full
        if defer:
            saved = self._retry_list() + ":defer"
            yield ContentBatch(changes=document_changes([]), cursor=uuid4().hex + ":" + saved)
        for batch in super().content(None):
            saved = self._retry_list()
            if saved:
                if defer:
                    saved += ":defer"
                batch = replace(batch, cursor=batch.cursor + ":" + saved)
            yield batch
        final = self._retry_list(complete=True)
        if saved != final:
            end = uuid4().hex + (":" + final if final else "")
            yield ContentBatch(changes=document_changes([]), cursor=end)

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        yield from self._changes(lambda: known, seen, listing=False, indexed_only=False)

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        if not self.context.full:
            return self._roots(known)
        # Re-read even a matching stamp, keeping the published revisions
        # so a failed download on this walk also schedules a retry.
        roots: set[str] = set()
        for change in self._upserts(known, roots):
            # Confirmation emits only deletes. A recovered replacement under
            # the same stamp needs a content read on the next walk.
            if change.root_id in missing:
                stamp = known[change.root_id].partition(":")[2]
                if stamp and stamp == change.source_revision.partition(":")[2]:
                    self._failed[stamp] = None
        return roots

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
        blanks: set[str] = getattr(self, "_blank_retries", set())
        errors: tuple[type[Exception], ...] = (ValueError, *self._item_errors)
        for doc in self._scan(seen):
            assert isinstance(doc, File)
            known = revisions()
            # Reconcile needs proof of readability only when there are
            # indexed roots it could delete. Once proved, skip new files.
            if indexed_only and (readable or not known) and doc.root_id not in known:
                continue
            stamp = known[doc.root_id].partition(":")[2] if self._unchanged(doc, known) else ""
            if (
                stamp
                and doc.root_id not in blanks
                and (listing or self._defer or (not self.context.full and stamp not in retries))
            ):
                # Deletion confirmation can find a file the first walk never tried.
                if stamp in retries:
                    retries.remove(stamp)
                    self._failed[stamp] = None
                readable = True
                continue
            if (
                not listing
                and not self.context.full
                and doc.size == 0
                and doc.root_id not in known
                and doc.title.lower().endswith(TEXT)
            ):
                if skipped is None:
                    skipped = doc.root_id, doc.version
                seen.remove(doc.root_id)
                continue
            try:
                change = self._document_change(
                    doc, published=known.get(doc.root_id), listing=listing
                )
            except errors as error:
                item_error = isinstance(error, self._item_errors) or (
                    isinstance(error, ValueError)
                    and getattr(error, "status", 0) in self._item_statuses
                )
                if not item_error or getattr(error, "transient", False):
                    raise
                failure = error.with_traceback(None)
                change = self._document_change(replace(doc, size=None))
            if change is None:
                readable = True
                seen.remove(doc.root_id)
                if stamp and not self.context.full:
                    # Confirm the blank without losing the published stamp.
                    blanks.add(doc.root_id)
                continue
            retries.discard(stamp)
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
                        self._failed[stamp] = None
                    if isinstance(doc, BlockedFile):
                        failure = doc.error
                    elif failure is None:
                        failure = ValueError("no_readable_items")
            if changed:
                if stamp and doc.root_id in blanks:
                    # Confirmation can only emit deletes. Re-read this replacement
                    # during the next content walk.
                    self._failed[stamp] = None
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
