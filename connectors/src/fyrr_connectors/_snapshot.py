"""Sources with bounded scans and no upstream change log."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from dataclasses import KW_ONLY, asdict, dataclass, replace
from datetime import datetime
from uuid import uuid4

from .arrow import Delete, Metadata, Section, Upsert, _instant
from .connector import (
    Connector,
    ContentBatch,
    ContentBatcher,
    DocumentPermission,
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


@dataclass(frozen=True)
class Document:
    root_id: str
    source_type: str
    source_uri: str
    title: str
    text: str
    _: KW_ONLY
    project: str | None = None
    status: str | None = None
    updated_at: datetime | None = None

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        from .local_files import _fit

        metadata = Metadata(
            source_uri=self.source_uri,
            source_type=self.source_type,
            title=_fit(self.title),
            project=_fit(self.project) if self.project else None,
            status=_fit(self.status) if self.status else None,
            # Hash the instant Arrow publishes, independent of the reading account's zone.
            updated_at=_instant("metadata.updated_at", self.updated_at),
        )
        text = self.title + "\n\n" + self.text if self.text else self.title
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


class Snapshot(Connector[SettingsT, ScopeT]):
    """Every retry scans from the start against the writer's durable revisions."""

    # What the running walk listed in a folder or prefix. None: the source reads none.
    _entries: int | None = None
    # A walk of this run found a folder or prefix without a single entry.
    _emptied = False

    def _listed(self, entries: int) -> None:
        """Count the entries of one page of a folder or prefix, also those that are no
        document. An unmounted disk and a mistyped prefix list nothing at all."""
        self._entries = (self._entries or 0) + entries

    def _of_files(self, root: str) -> bool:
        """Whether `root` comes from the folder or prefix that `_listed` counts."""
        return True

    def documents(self) -> Iterator[Document]:
        raise NotImplementedError

    def _scan(self, seen: set[str]) -> Iterator[Document]:
        if self.context.permissions != "fixed" and not (
            self.context.permissions == "sync" and isinstance(self, SyncedSnapshot)
        ):
            raise ValueError("fixed_readers_required")
        self._entries = None
        for doc in self.documents():
            check_text("root_id", doc.root_id, MAX_ID_BYTES)
            if doc.root_id in seen or len(seen) >= MAX_ENTRIES:
                raise ValueError("invalid_snapshot")
            if len(doc.source_uri.encode()) > MAX_URI_BYTES:
                continue
            seen.add(doc.root_id)
            yield doc
        self._emptied |= self._entries == 0

    def _roots(self) -> set[str]:
        roots: set[str] = set()
        for _ in self._scan(roots):
            pass
        return roots

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        # As in `_deletes`, only the documents that two walks miss are gone.
        roots = self._roots() | self._roots()
        if self._emptied:
            # A complete listing deletes what it does not name.
            known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            for _ in self._deletable(known.keys() - roots):
                pass
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)

    def _document_change(self, doc: Document) -> Upsert:
        readers = self.context.readers if self.context.permissions == "fixed" else ()
        change = doc.upsert(readers, self.context.limits.document_max_bytes)
        # A replacement must not inherit grants proved against the old text.
        if self.context.permissions == "sync":
            return replace(change, permission_revision="fyrr:require-proof:v1")
        return change

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        for doc in self._scan(seen):
            change = self._document_change(doc)
            if known.get(doc.root_id) != change.source_revision:
                yield change

    def _deletes(self, missing: set[str]) -> Iterator[Delete]:
        # A walk can miss a document, as when a page boundary shifts under it, and the source
        # can change between two walks. Only the documents that both miss are gone.
        if missing:
            for root in self._deletable(missing - self._roots()):
                yield Delete(root_id=root)

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        """The live documents among `missing`. Fails after the last one if a folder or
        prefix that lists nothing may hold others."""
        if not missing:
            return
        lookup = self.context.lookup_revisions
        if lookup is None:
            raise ValueError("revision_view_unavailable")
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
        self, changes: Iterable[Upsert | Delete], batcher: ContentBatcher
    ) -> Iterator[ContentBatch]:
        for change in changes:
            row = batcher.encode(change)
            if batcher.oversized(row) and isinstance(change, Upsert):
                row = batcher.encode(replace(change, sections=[Section(text="\0")]))
            if not batcher.fits(row):
                yield ContentBatch(changes=batcher.take()[1], cursor=uuid4().hex)
            batcher.add(row)
            if batcher.full:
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
        yield from self._batches(self._deletes(known.keys() - seen), batcher)


@dataclass(frozen=True)
class Grant:
    revision: str
    readers: tuple[str, ...]


def _readers(access: dict[str, Grant]) -> set[str]:
    return {reader for grant in access.values() for reader in grant.readers}


class SyncedSnapshot(Snapshot[SettingsT, ScopeT]):
    """Complete direct grants, separate from content and any fixed audience."""

    def access(self) -> dict[str, Grant]:
        """Return readers and the revision they actually saw for each root.

        Use _access_revisions() for scan-based content. Custom renderers must
        exclude quarantined documents and apply the same limits as content.
        """
        raise NotImplementedError

    def _access_revisions(self) -> dict[str, str]:
        # A newly eligible reader must not see an older (possibly redacted)
        # version while the content sync is behind or a replacement is quarantined.
        current = {}
        batcher = ContentBatcher(self.context.limits)
        for doc in self._scan(set()):
            change = self._document_change(doc)
            if change.sections[0].text == "\0":
                continue
            if not batcher.oversized(batcher.encode(change)):
                current[doc.root_id] = change.source_revision
        return current

    def _checked_access(self) -> dict[str, Grant]:
        result = self.access()
        if len(result) > MAX_ENTRIES:
            raise ValueError("invalid_snapshot")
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

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        if self.context.permissions == "fixed":
            return
        readers, _ = self._confirmed_access()
        ids = sorted(token[4:] for token in readers)
        snapshot = uuid4().hex
        yield from self.split_batches(
            SyncKind.MEMBERS,
            cursor,
            (SourceUser(id=user, active=True) for user in ids),
            lambda rows, part, last: PrincipalBatch(
                snapshot_id=snapshot, part=part, last=last, users=rows, cursor=snapshot
            ),
        )
