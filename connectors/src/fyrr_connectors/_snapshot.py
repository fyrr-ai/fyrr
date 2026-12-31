"""Sources with bounded scans and no upstream change log."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Iterator
from dataclasses import KW_ONLY, asdict, dataclass, fields, replace
from datetime import datetime
from functools import cache
from time import monotonic
from typing import Protocol, overload
from uuid import uuid4

from ._files import FORMATS, HTML, TEXT, file_sections, file_text
from ._local_probe import SUBTITLES
from .arrow import Delete, Metadata, Section, Upsert, _instant, rows_to_json
from .connector import (
    Connector,
    ContentBatch,
    ContentBatcher,
    DocumentPermission,
    EncodedChange,
    Limits,
    ListingBatch,
    PermissionBatch,
    PrincipalBatch,
    ScopeT,
    SettingsT,
    SourceUser,
    SyncKind,
    _scan_batches,
)
from .validate import (
    MAX_ID_BYTES,
    MAX_REVISION_BYTES,
    MAX_URI_BYTES,
    check_readers,
    check_text,
)

MAX_ENTRIES = 100_000
# A replaced document stays in the index until two walks miss it.
MAX_KNOWN = 2 * MAX_ENTRIES
BATCH_SECONDS = 60


@dataclass(frozen=True)
class _Entry:
    root_id: str
    source_type: str
    source_uri: str
    title: str
    _: KW_ONLY
    project: str | None = None
    status: str | None = None
    updated_at: datetime | None = None

    def _metadata(self) -> Metadata:
        from .local_files import _fit

        return Metadata(
            source_uri=self.source_uri,
            source_type=self.source_type,
            title=_fit(self.title),
            project=_fit(self.project) if self.project else None,
            status=_fit(self.status) if self.status else None,
            # Hash the instant Arrow publishes, independent of the reading account's zone.
            updated_at=_instant("metadata.updated_at", self.updated_at),
        )

    def _upsert(self, text: str, readers: tuple[str, ...], limit: int) -> Upsert:
        metadata = self._metadata()
        text = self.title + "\n\n" + text if text else self.title
        digest = hashlib.sha256(
            json.dumps([asdict(metadata), sorted(readers)], default=str).encode()
        )
        # JSON can carry half of a surrogate pair, such as an emoji cut in two.
        body = text.encode("utf-8", "replace")
        text = body.decode()
        digest.update(body)
        if not text.strip() or "\0" in text or len(body) > limit:
            text = "\0"
        return Upsert(
            root_id=self.root_id,
            source_revision=digest.hexdigest(),
            metadata=metadata,
            sections=[Section(text=text)],
            readers=readers,
        )


@dataclass(frozen=True)
class Document(_Entry):
    text: str
    _: KW_ONLY
    author: str | None = None
    author_account: str | None = None
    assignee_account: str | None = None
    attributes: tuple[str, ...] = ()

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        from ._filters import accounts

        change = self._upsert(self.text, readers, limit)
        # Display names follow the next edit. A rename alone must neither
        # republish a snapshot nor invalidate the proof of its revision.
        if self.author or self.attributes or self.author_account or self.assignee_account:
            return replace(
                change,
                metadata=accounts(
                    replace(change.metadata, author=self.author),
                    self.author_account,
                    self.assignee_account,
                ),
                attributes=self.attributes,
            )
        return change


# Bump to force a new download. Page and heading labels follow the next edit.
EXTRACTION_VERSION = "1"


@dataclass(frozen=True)
class File(_Entry):
    """A listed file. Read the listed version only, while its source session is open."""

    version: str
    size: int | None  # None when the service cannot deliver the original bytes.
    read: Callable[[], bytes | None]

    def stamp(self, readers: tuple[str, ...], limits: Limits) -> str:
        inputs = [
            EXTRACTION_VERSION,
            self.version,
            self.size,
            [
                _instant("metadata.updated_at", self.updated_at)
                if field.name == "updated_at"
                else getattr(self, field.name)
                for field in fields(_Entry)
            ],
            sorted(readers),
            limits.document_max_bytes,
            limits.max_bytes,
        ]
        return hashlib.sha256(json.dumps(inputs, default=str).encode()).hexdigest()

    def matches(self, known: str, readers: tuple[str, ...], limits: Limits) -> bool:
        digest, _, stamp = known.partition(":")
        return re.fullmatch(r"[a-f0-9]{64}", digest) is not None and stamp == self.stamp(
            readers, limits
        )

    def download(self, limit: int) -> bytes | None:
        from ._http import MAX_RESPONSE

        return (
            self.read() if self.size is not None and self.size <= min(limit, MAX_RESPONSE) else None
        )

    def revision(self, data: bytes, readers: tuple[str, ...], limits: Limits) -> str:
        return hashlib.sha256(data).hexdigest() + ":" + self.stamp(readers, limits)

    @staticmethod
    def legacy(known: str) -> bool:
        return re.fullmatch(r"[a-f0-9]{64}", known) is not None

    def legacy_revision(self, digest: str) -> str:
        return hashlib.sha256((digest + self.version).encode()).hexdigest()

    def render(
        self,
        readers: tuple[str, ...],
        limits: Limits,
        *,
        legacy: bool = False,
        published: str | None = None,
        listing: bool = False,
    ) -> Upsert | None:
        from .local_files import _CONTROLS, _subtitles

        limit = limits.document_max_bytes
        data = self.download(limit)
        name = self.title.lower()
        subtitles: list[Section] | None = None
        if data is None:
            text = "\0"
        elif name.endswith(FORMATS + HTML):
            revision = self.revision(data, readers, limits)
            try:
                sections = (
                    [Section(text=file_text(self.title, data, limit))]
                    if legacy
                    else file_sections(
                        self.title,
                        data,
                        limit,
                        title=self.title,
                        allow_flat=listing or revision == published,
                    )
                )
            except (ValueError, OSError) as error:
                raise RuntimeError("document_worker_failed") from error
            if not sections:
                return None
            text = sections[0].text
            if not legacy and text != "\0":
                return Upsert(
                    root_id=self.root_id,
                    source_revision=revision,
                    metadata=self._metadata(),
                    sections=sections,
                    readers=readers,
                )
        else:
            try:
                text = data.decode("utf-8-sig")
                if name.endswith(tuple(SUBTITLES)):
                    subtitles = _subtitles(text.translate(_CONTROLS), vtt=name.endswith(".vtt"))
                    text = "\0" if subtitles is None else "".join(part.text for part in subtitles)
            except UnicodeDecodeError:
                text = "\0"
        if not text.strip():
            return None
        change = self._upsert(text, readers, limit)
        # A quarantine marker must never be usable as proof of readable content.
        if data is None or change.sections[0].text == "\0":
            return replace(change, source_revision="invalid:" + self.stamp(readers, limits))
        if subtitles:
            title = self.title.encode("utf-8", "replace").decode()
            first = replace(subtitles[0], text=f"{title}\n\n{subtitles[0].text}")
            change = replace(change, sections=[first, *subtitles[1:]])
        if legacy:
            # Until content migrates this root, both accounts must prove the old
            # digest of the rendered document and its listed version.
            return replace(change, source_revision=self.legacy_revision(change.source_revision))
        return replace(change, source_revision=self.revision(data, readers, limits))


class _DocumentSource(Protocol):
    def documents(self) -> Iterator[Document]: ...


def _chunk_count(body: bytes) -> int:
    """Match the writer's chunk.rs, including UTF-8 and preferred breaks."""
    start = count = 0
    while len(body) - start > 16_384:
        end = start + 16_384
        while body[end] & 0xC0 == 0x80:
            end -= 1
        for separator in (b"\n\n", b"\n", b". ", b" "):
            split = body.rfind(separator, start, end)
            if split > (start + end) // 2:
                end = split + len(separator)
                break
        start = end
        count += 1
    return count + int(start < len(body))


class Snapshot(Connector[SettingsT, ScopeT]):
    """Every retry scans from the start against the writer's durable revisions."""

    # What the running walk listed in a folder or prefix. None: the source reads none.
    _entries: int | None = None
    # A walk of this run found a folder or prefix without a single entry.
    _emptied = False
    _first_walk: tuple[int, set[str]] | None = None
    _listing_blanks: set[str] | None = None

    def _without_text(self) -> int:
        if self._listing_blanks is not None:
            return len(self._listing_blanks)
        if self._first_walk is None:
            return 0
        # Only blanks leave the set, including those recognized from a checkpoint.
        # A buffered block can finish rendering after the iterator ends.
        listed, retained = self._first_walk
        return listed - len(retained)

    def _listed(self, entries: int) -> None:
        """Count the entries of one page of a folder or prefix, also those that are no
        document. An unmounted disk and a mistyped prefix list nothing at all."""
        self._entries = (self._entries or 0) + entries

    def _unread_reason(self, root: str) -> str | None:
        """The failure of the part that owns this root, if any."""
        return None

    def _of_files(self, root: str) -> bool:
        """Whether `root` comes from the folder or prefix that `_listed` counts."""
        return True

    @property
    def _fixed_readers(self) -> tuple[str, ...]:
        return self.context.readers if self.context.permissions == "fixed" else ()

    def documents(self) -> Iterator[Document | File]:
        raise NotImplementedError

    @overload
    def _scan(self: _DocumentSource, seen: set[str]) -> Iterator[Document]: ...

    @overload
    def _scan(self, seen: set[str]) -> Iterator[Document | File]: ...

    def _scan(self, seen: set[str]) -> Iterator[Document | File]:
        if self.context.permissions != "fixed" and not (
            self.context.permissions == "sync" and isinstance(self, SyncedSnapshot)
        ):
            raise ValueError("fixed_readers_required")
        self._entries = None
        listed = 0
        files = False
        for doc in self.documents():
            check_text("root_id", doc.root_id, MAX_ID_BYTES)
            if doc.root_id in seen:
                raise ValueError("invalid_snapshot")
            if len(seen) >= MAX_ENTRIES:
                raise ValueError("document_limit")
            if len(doc.source_uri.encode()) > MAX_URI_BYTES:
                continue
            seen.add(doc.root_id)
            listed += 1
            files |= isinstance(doc, File)
            yield doc
        # Do not count the second walk that confirms deletions.
        if self._first_walk is None and self._listing_blanks is None:
            self._first_walk = (listed, seen) if files else (0, set())
        self._emptied |= self._entries == 0

    def _roots(self, known: dict[str, str]) -> set[str]:
        return self._walk(lambda: known, indexed_only=False)

    def _walk(self, revisions: Callable[[], dict[str, str]], *, indexed_only: bool) -> set[str]:
        roots: set[str] = set()
        for doc in self._scan(roots):
            if not isinstance(doc, File):
                continue
            known = revisions()
            # Reconcile can only delete indexed roots. Leave new files for content.
            if indexed_only and doc.root_id not in known:
                continue
            if not self._unchanged(doc, known):
                change = self._document_change(doc, listing=True)
                if change is None:
                    roots.remove(doc.root_id)
                else:
                    known[doc.root_id] = change.source_revision
        return roots

    _reconcile_revisions = False

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        # Consume the revision stream at most once, on the first eligible file
        # or when the empty-source guard needs it.
        @cache
        def revisions() -> dict[str, str]:
            return self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))

        self._listing_blanks = set()
        # As in _deletes, only the documents that two walks miss are gone.
        if self._reconcile_revisions and not self.context.full and self.context.next_revisions:
            roots = self._walk(revisions, indexed_only=True) | self._walk(
                revisions, indexed_only=True
            )
        else:
            walked: dict[str, str] = {}
            roots = self._roots(walked) | self._roots(walked)
        if self._unread_parts:
            roots.update(root for root in revisions() if self._unread_reason(root))
        # Count each blank once, unless either walk kept its ID. Never add
        # it to the reconciliation rows: that would preserve the old text.
        self._listing_blanks.difference_update(roots)
        if self._emptied:
            for _ in self._deletable(revisions().keys() - roots):
                pass
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)

    def _unchanged(self, doc: File, known: dict[str, str]) -> bool:
        return doc.matches(known.get(doc.root_id, ""), self._fixed_readers, self.context.limits)

    @overload
    def _document_change(
        self,
        doc: Document,
        *,
        legacy: bool = False,
        published: str | None = None,
        listing: bool = False,
    ) -> Upsert: ...

    @overload
    def _document_change(
        self,
        doc: File,
        *,
        legacy: bool = False,
        published: str | None = None,
        listing: bool = False,
    ) -> Upsert | None: ...

    def _document_change(
        self,
        doc: Document | File,
        *,
        legacy: bool = False,
        published: str | None = None,
        listing: bool = False,
    ) -> Upsert | None:
        if isinstance(doc, File):
            change = doc.render(
                self._fixed_readers,
                self.context.limits,
                legacy=legacy,
                published=published,
                listing=listing,
            )
            if change is None:
                if self._listing_blanks is not None:
                    self._listing_blanks.add(doc.root_id)
                return None
        else:
            change = doc.upsert(self._fixed_readers, self.context.limits.document_max_bytes)
        # A replacement must not inherit grants proved against the old text.
        if self.context.permissions == "sync":
            return replace(change, permission_revision="fyrr:require-proof:v1")
        return change

    def _readable(self, doc: Document | File) -> bool:
        """Did the read yield blank text or a document that fits writer preparation?"""
        change = self._document_change(doc)
        if change is None:
            return True
        text = change.sections[0].text
        if text == "\0":
            return False
        limits = self.context.limits
        batcher = ContentBatcher(limits)
        row = batcher.encode(change)
        return not batcher.oversized(row) and self._fits_preparation(row)

    def _fits_preparation(self, row: EncodedChange, known: dict[str, str] | None = None) -> bool:
        """Check the writer's change budget, reusing an existing revision page if available."""
        limits = self.context.limits
        if not limits.record_bytes:
            return True

        # prepare/bounds.rs weighs the compact JSON change plus one record per
        # chunk. Snapshot documents have no connector map or supplied vectors.
        [value] = rows_to_json(row.rows)
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        chunks = sum(_chunk_count(section["text"].encode()) for section in value["sections"])
        left = limits.change_max_bytes - len(encoded) - limits.record_bytes * chunks
        if left < 0:
            return False
        # The writer fills in the prior revision before weighing a replacement.
        # Only look it up when even a fully escaped revision could change the verdict.
        field = len(',"expected_prior_revision":')
        lookup = self.context.lookup_revisions
        if left < field + 2 + 2 * MAX_REVISION_BYTES:
            root = value["root_id"]
            if known is None:
                known = lookup([root]) if lookup else {}
            prior = known.get(root)
            if prior is not None:
                return field + len(json.dumps(prior, ensure_ascii=False).encode()) <= left
        return True

    def _listed_change(
        self, doc: Document | File, known: dict[str, str], seen: set[str]
    ) -> Upsert | None:
        if isinstance(doc, File) and not self.context.full:
            if self._unchanged(doc, known):
                return None
            # A zero-byte replacement still needs a conditional read before deletion.
            if doc.size == 0 and doc.root_id not in known and doc.title.lower().endswith(TEXT):
                seen.remove(doc.root_id)
                return None
        change = self._document_change(doc, published=known.get(doc.root_id))
        if change is None:
            seen.remove(doc.root_id)
        elif known.get(doc.root_id) != change.source_revision:
            return change
        return None

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        for doc in self._scan(seen):
            if change := self._listed_change(doc, known, seen):
                yield change

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        self._known = known
        # A full read can discover blank text even under the same stamp.
        return self._roots({} if self.context.full else known)

    def _partial_listing(
        self,
        cursor: str | None,
        retain: Callable[[dict[str, str], set[str]], Iterable[str]] | None = None,
    ) -> Iterator[ListingBatch]:
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            if retain is not None:
                roots.update(retain(self._known, roots))
            else:
                roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _deletes(self, known: dict[str, str], seen: set[str]) -> Iterator[Delete]:
        # A walk can miss a document, as when a page boundary shifts under it, and the source
        # can change between two walks. Only the documents that both miss are gone.
        if missing := known.keys() - seen:
            confirmed = self._confirm_roots(known, missing)
            for root in self._deletable(missing - confirmed):
                yield Delete(root_id=root)

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        """The live documents among `missing`. Fails after the last one if a folder or
        prefix that lists nothing may hold others."""
        if not missing:
            return
        lookup = self.context.lookup_revisions
        if lookup is None:
            raise ValueError("revision_view_unavailable")
        if self._unread_parts:
            missing = {root for root in missing if not self._unread_reason(root)}
            if not missing:
                return
        gone = sorted(missing)
        # A pending delete has no live revision.
        live = lookup(gone)
        held = False
        for root in gone:
            if root not in live:
                continue
            if self._emptied and self._of_files(root):
                held = True
            else:
                yield root
        if held:
            raise ValueError("file_source_empty")

    def _batches(
        self,
        changes: Iterable[Upsert | Delete | tuple[Upsert, Callable[[], None]] | None],
        batcher: ContentBatcher,
    ) -> Iterator[ContentBatch]:
        # Hand over slow downloads before the worker deadline, even below max_rows.
        due = monotonic() + BATCH_SECONDS
        for change in changes:
            # Blank files advance the cursor without producing rows.
            added = None
            if isinstance(change, tuple):
                change, added = change
            if change is not None:
                row = batcher.encode(change)
                if batcher.oversized(row) and isinstance(change, Upsert):
                    row = batcher.encode(replace(change, sections=[Section(text="\0")]))
                if not batcher.fits(row):
                    yield ContentBatch(changes=batcher.take()[1], cursor=uuid4().hex)
                batcher.add(row)
                # A size flush above belongs to the preceding checkpoint. A
                # full batch below must already cover its last quarantine row.
                if added:
                    added()
            if batcher.full or monotonic() >= due:
                due = monotonic() + BATCH_SECONDS
                yield ContentBatch(changes=batcher.take()[1], cursor=uuid4().hex)
        if batcher:
            yield ContentBatch(changes=batcher.take()[1], cursor=uuid4().hex)

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        seen: set[str] = set()
        batcher = ContentBatcher(self.context.limits)
        # Only a complete first walk can tell us what might be missing.
        yield from _scan_batches(
            self._batches(self._upserts(known, seen), batcher), batcher, cursor
        )
        yield from self._batches(self._deletes(known, seen), batcher)


@dataclass(frozen=True)
class Grant:
    revision: str
    readers: tuple[str, ...]


def _readers(access: dict[str, Grant]) -> set[str]:
    return {reader for grant in access.values() for reader in grant.readers}


def _pending_stamps(cursors: tuple[str, ...]) -> set[str]:
    pending: set[str] = set()
    for cursor in cursors:
        # Dropbox stores the common stamp prefix once. Graph can append
        # a files3 checkpoint after the comma-separated retry list.
        prefix, _, tail = cursor.partition(":")
        if tail and prefix != "files3":
            tag = "dbx:" if prefix == "dbx" else ""
            pending.update(tag + stamp for stamp in tail.partition(":")[0].split(","))
    return pending


class SyncedSnapshot(Snapshot[SettingsT, ScopeT]):
    """Complete direct grants, separate from content and any fixed audience."""

    def access(self) -> dict[str, Grant]:
        """Return readers and the revision they actually saw for each root.

        Use _access_revisions() for scan-based content. Custom renderers must
        exclude quarantined documents and apply the same limits as content.
        """
        raise NotImplementedError

    _primary_reads: dict[str, Callable[[], bytes | None]] | None = None
    _verify_files: dict[str, File] | None = None

    def _retry_revision(self, doc: File) -> Upsert | None:
        from ._file_scan import FileScan

        assert isinstance(self, FileScan)
        errors: tuple[type[Exception], ...] = (ValueError, *self._item_errors)
        try:
            return self._document_change(doc, published=self._known.get(doc.root_id))
        except errors as error:
            # Only a per-file failure can leave the rest of the scan intact.
            if getattr(error, "transient", False) or (
                not isinstance(error, self._item_errors)
                and getattr(error, "status", 0) not in self._item_statuses
            ):
                raise
            return None

    def _access_revisions(self) -> dict[str, str]:
        # A newly eligible reader must not see an older (possibly redacted)
        # version while the content sync is behind or a replacement is quarantined.
        current = {}
        pending = _pending_stamps(self.context.related_cursors)
        verify_all = "verify-all-files" in self.context.related_cursors or not pending.isdisjoint(
            ("*", "dbx:*")
        )
        batcher = ContentBatcher(self.context.limits)
        for doc in self._scan(set()):
            if isinstance(doc, File) and self.context.next_revisions is not None:
                # The primary list must still name the indexed version. Each profile
                # proves the bytes independently, even on a stamp hit.
                known = self._known.get(doc.root_id, "")
                if doc.matches(known, (), self.context.limits):
                    if verify_all and self._verify_files is not None:
                        # Keep the listing as a candidate until a profile
                        # matches it, then check the primary bytes once.
                        current[doc.root_id] = known
                        self._verify_files[doc.root_id] = doc
                        if self._primary_reads is None:
                            self._primary_reads = {}
                        self._primary_reads[doc.root_id] = doc.read
                        continue
                    if verify_all or (pending and known.partition(":")[2] in pending):
                        change = self._retry_revision(doc)
                        if change is None or change.source_revision != known:
                            continue
                    else:
                        current[doc.root_id] = known
                        if self._primary_reads is not None:
                            self._primary_reads[doc.root_id] = doc.read
                        continue
                elif doc.legacy(known):
                    change = self._document_change(doc, legacy=True)
                else:
                    continue
            else:
                change = self._document_change(doc)
            if change is None or change.sections[0].text == "\0":
                continue
            if not batcher.oversized(batcher.encode(change)):
                current[doc.root_id] = change.source_revision
        return current

    def _checked_access(self) -> dict[str, Grant]:
        result = self.access()
        if len(result) > MAX_ENTRIES:
            raise ValueError("document_limit")
        checked = {}
        for root, grant in result.items():
            check_text("root_id", root, MAX_ID_BYTES)
            check_text("source_revision", grant.revision, MAX_REVISION_BYTES)
            if self.context.next_revisions is not None and self._known.get(root) != grant.revision:
                continue
            readers = grant.readers
            check_readers("readers", readers)
            if len(readers) != len(set(readers)):
                raise ValueError("invalid_permission_readers")
            for reader in readers:
                if not reader.startswith("usr:"):
                    raise ValueError("invalid_permission_reader")
            checked[root] = grant
        return checked

    def _confirmed_access(self) -> tuple[set[str], dict[str, Grant]]:
        """The readers and the grants that two passes both find. The passes as a whole need
        not be equal: on a busy source some document changes between them every time."""
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        first, second = self._checked_access(), self._checked_access()
        if self._unread_parts:
            # One failed pass rules out new grants, even for a document seen
            # before the failure. Silence keeps a published grant. An empty
            # grant revokes it on a definite refusal.
            for root in self._known.keys() | first.keys() | second.keys():
                if reason := self._unread_reason(root):
                    first.pop(root, None)
                    second.pop(root, None)
                    if reason == "transient_failure":
                        self._known.pop(root, None)
        readers = _readers(first)
        # A failed read hides everything from a reader. One alone must not revoke it all.
        if readers != _readers(second):
            raise ValueError("unstable_permissions")
        grants = {}
        for root, grant in first.items():
            again = second.get(root)
            if again and again.revision == grant.revision:
                both = set(again.readers).intersection(grant.readers)
                grants[root] = replace(grant, readers=tuple(r for r in grant.readers if r in both))
        return readers, grants

    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        if self.context.permissions == "fixed":
            return
        _, access = self._confirmed_access()

        def grants() -> Iterator[DocumentPermission]:
            # Missing from a complete scan means revoke, even before a content delete.
            for root in sorted(self._known.keys() | access.keys()):
                grant = access.get(root)
                readers = grant.readers if grant else ()
                revision = hashlib.sha256(json.dumps(readers).encode()).hexdigest()
                # Permissions can publish before pending content. The writer
                # must never apply a new reader's proof to the older rows.
                if grant and readers:
                    revision = f"fyrr:proof:v1:{grant.revision}:{revision}"
                yield DocumentPermission(
                    root_id=root, permission_revision=revision, readers=readers
                )

        end = uuid4().hex
        yield from self.split_batches(
            SyncKind.PERMISSIONS,
            cursor,
            grants(),
            lambda rows, part, last: PermissionBatch(documents=rows, cursor=end),
        )

    def _member_users(self, ids: list[str]) -> Iterator[SourceUser]:
        for user in ids:
            yield SourceUser(id=user, active=True)

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        if self.context.permissions == "fixed":
            return
        readers, _ = self._confirmed_access()
        # A partial identity snapshot would remove previously published users.
        if "transient_failure" in self._unread_parts.values():
            return
        ids = sorted(token[4:] for token in readers)
        snapshot = uuid4().hex
        yield from self.split_batches(
            SyncKind.MEMBERS,
            cursor,
            self._member_users(ids),
            lambda rows, part, last: PrincipalBatch(
                snapshot_id=snapshot, part=part, last=last, users=rows, cursor=snapshot
            ),
        )
