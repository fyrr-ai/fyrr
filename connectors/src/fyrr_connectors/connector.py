"""The connector API: one method per sync kind, each yielding contract batches.

fyrr runs one sync kind of one source per call, in the source's own process.
It passes the last durable cursor (`None` for a first or reset sync);
every yielded batch carries the opaque cursor *after* it, which fyrr stores
once the batch's envelope is durable. A connector keeps no other
state. A document never spans batches; keep each content batch
within `context.limits`.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from typing import ClassVar, Generic, TypeVar
from uuid import uuid4

import pyarrow as pa

from .arrow import Delete, Upsert, batch_weight, document_changes, join_document_changes
from .config import ConfigModel, NoConfig
from .validate import MAX_READERS, ContractViolation

SettingsT = TypeVar("SettingsT", bound=ConfigModel)
EntryT = TypeVar("EntryT")
BatchT = TypeVar("BatchT", bound="Batch")
ScopeT = TypeVar("ScopeT", bound=ConfigModel)


class SyncKind(StrEnum):
    """A source's independent syncs."""

    CONTENT = "content"
    PERMISSIONS = "permissions"
    MEMBERS = "members"
    RECONCILE = "reconcile"


@dataclass(frozen=True, kw_only=True)
class Limits:
    """Bounds of fyrr and its configuration."""

    #: Rows per content batch, entries per other batch: 256.
    max_rows: int
    #: Complete Arrow buffer bytes per content batch, and bytes of every batch's
    #: JSON header: 256 MiB, or `writer.commit.group_max_bytes` where that is less.
    max_bytes: int
    #: Text bytes per document (`writer.document_max_bytes`); larger ones are quarantined.
    document_max_bytes: int
    row_error: int | None = None
    retention_days: int | None = None


@dataclass(frozen=True, kw_only=True)
class SourceContext(Generic[SettingsT, ScopeT]):
    """One configured source, as the connector sees it."""

    source_id: str
    #: `sync` (map the source's permissions) or `fixed`.
    permissions: str
    #: The configured readers of a `fixed` connection.
    readers: tuple[str, ...]
    settings: SettingsT
    scope: ScopeT
    limits: Limits
    #: Bounded callbacks over the pinned publication and durable pending envelopes.
    lookup_revisions: Callable[[list[str]], dict[str, str]] | None = None
    next_revisions: Callable[[], list[tuple[str, str]]] | None = None

    def all_revisions(self, limit: int, error: Exception) -> dict[str, str]:
        """The whole revision view, root to revision, read from `next_revisions`
        (empty without it); `error` once it holds more than `limit` roots."""
        known: dict[str, str] = {}
        if self.next_revisions:
            while page := self.next_revisions():
                known.update(page)
                if len(known) > limit:
                    raise error
        return known


@dataclass(frozen=True, kw_only=True)
class ContentBatch:
    """Complete document changes, built with `fyrr_connectors.document_changes`."""

    changes: pa.RecordBatch
    cursor: str


@dataclass(frozen=True, kw_only=True)
class DocumentPermission:
    root_id: str
    permission_revision: str
    readers: Sequence[str]
    containers: Sequence[str] = ()


@dataclass(frozen=True, kw_only=True)
class ContainerGrant:
    container_id: str
    container_kind: str
    permission_revision: str
    readers: Sequence[str]


@dataclass(frozen=True, kw_only=True)
class PermissionBatch:
    documents: Sequence[DocumentPermission] = ()
    container_grants: Sequence[ContainerGrant] = ()
    cursor: str


class EmailVerification(StrEnum):
    """Source evidence; only verified organization-managed addresses auto-link."""

    UNVERIFIED = "unverified"
    VERIFIED_CORPORATE = "verified_corporate"
    VERIFIED_PERSONAL = "verified_personal"


@dataclass(frozen=True, kw_only=True)
class SourceUser:
    id: str
    active: bool
    email: str | None = None
    email_verification: EmailVerification = EmailVerification.UNVERIFIED


@dataclass(frozen=True, kw_only=True)
class SourceGroup:
    id: str
    members: Sequence[str]


@dataclass(frozen=True, kw_only=True)
class PrincipalBatch:
    """One part of a full snapshot of the source's users and groups."""

    snapshot_id: str
    part: int
    last: bool
    users: Sequence[SourceUser] = ()
    groups: Sequence[SourceGroup] = ()
    cursor: str


@dataclass(frozen=True, kw_only=True)
class ListingBatch:
    """One part of a full-ID listing. Set `complete` only on the final part
    and only when the listing saw every document in scope: an incomplete
    listing never deletes anything."""

    listing_id: str
    part: int
    last: bool
    complete: bool
    root_ids: Sequence[str]
    cursor: str


Batch = ContentBatch | PermissionBatch | PrincipalBatch | ListingBatch


class Connector(Generic[SettingsT, ScopeT]):
    """Base class of a connector. Override `content` and, when the source
    supports them, `permissions`, `members` and `listing`; the provider
    metadata derives its sync kinds from the overridden methods."""

    #: The model of the source's `settings` table.
    Settings: ClassVar[type[ConfigModel]] = NoConfig
    #: The model of the source's `scope` table.
    Scope: ClassVar[type[ConfigModel]] = NoConfig

    def __init__(self, context: SourceContext[SettingsT, ScopeT]) -> None:
        self.context = context

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        """Document changes since `cursor`."""
        raise NotImplementedError

    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        """Per-document readers and container grants since `cursor`."""
        raise NotImplementedError

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        """A full snapshot of the source's users and groups."""
        raise NotImplementedError

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        """A full-ID listing of every document in scope (reconcile)."""
        raise NotImplementedError

    def split_batches(
        self,
        kind: SyncKind,
        cursor: str | None,
        entries: Iterable[EntryT],
        make: Callable[[list[EntryT], int, bool], BatchT],
    ) -> Iterator[BatchT]:
        """Cut `entries` into the batches `make(entries, part, last)` builds,
        each within `limits.max_rows` entries and `limits.max_bytes` bytes of
        the exact header fyrr receives: the first starts at `cursor`, every
        later one at the cursor of the batch before it. Parts are greedy: each
        takes every entry that fits it, measured as final only for the final
        entry. `entries` is read lazily: a part is yielded as soon as the next
        entry cannot join it, and one entry more is read only to learn whether
        an entry that fits only as final is the last. `make(..., last=True)`
        may measure such a candidate before `entries` is exhausted, and must
        then encode no longer than the final batch it builds afterwards.
        Raises `ContractViolation` for an entry that cannot fit a batch alone."""
        from .runtime import header_bytes

        width = max(1, min(self.context.limits.max_rows, MAX_READERS))
        limit = self.context.limits.max_bytes

        def size(batch: BatchT) -> int:
            return header_bytes(self.context.source_id, kind, cursor, batch)

        items = iter(entries)
        ahead: list[EntryT] = []

        def pull() -> list[EntryT]:
            if ahead:
                return [ahead.pop()]
            for entry in items:
                return [entry]
            return []

        def is_last() -> bool:
            if not ahead:
                ahead.extend(pull())
            return not ahead

        part = 0
        pending: list[EntryT] = []
        empty = estimate = size(make([], part, False))
        while pulled := pull():
            entry = pulled[0]
            if pending and len(pending) < width:
                # An upper bound: each entry adds its JSON and at most one ", ".
                grown = estimate + size(make([entry], part, False)) - empty + 2
                if grown > limit:
                    grown = size(make([*pending, entry], part, False))
                if grown <= limit or (
                    size(make([*pending, entry], part, True)) <= limit and is_last()
                ):
                    pending.append(entry)
                    estimate = grown
                    continue
            if pending:
                batch = make(pending, part, False)
                yield batch
                cursor, part = batch.cursor, part + 1
                empty = size(make([], part, False))
            pending = [entry]
            estimate = size(make(pending, part, False))
            if estimate > limit and not is_last():
                raise ContractViolation("an entry exceeds limits.max_bytes alone")
        final = make(pending, part, True)
        if size(final) > limit and len(pending) > 1:
            # The last entry joined as a non-final part, and the final one
            # encodes longer: it goes alone.
            batch = make(pending[:-1], part, False)
            yield batch
            cursor, part = batch.cursor, part + 1
            final = make(pending[-1:], part, True)
        if size(final) > limit:
            raise ContractViolation("an entry exceeds limits.max_bytes alone")
        yield final

    def listing_batches(
        self, cursor: str | None, roots: Iterable[str], complete: Callable[[], bool]
    ) -> Iterator[ListingBatch]:
        """Cut the root IDs a `listing(cursor)` found into parts under one new
        listing ID, each within `limits.max_rows` IDs and `limits.max_bytes`
        (`split_batches`). `roots` is read lazily, so a listing streams.
        `complete` is called once `roots` is exhausted and says whether the
        listing saw every document in scope."""
        listing_id = uuid4().hex
        complete = cache(complete)
        walked: list[bool] = []

        def walk() -> Iterator[str]:
            yield from roots
            walked.append(True)

        return self.split_batches(
            SyncKind.RECONCILE,
            cursor,
            walk(),
            lambda ids, part, last: ListingBatch(
                listing_id=listing_id,
                part=part,
                last=last,
                # Before `roots` ends, a final part is measured as complete: the
                # shorter of the two.
                complete=last and (complete() if walked else True),
                root_ids=ids,
                cursor=f"{listing_id}:{part}",
            ),
        )

    @classmethod
    def sync_kinds(cls) -> list[SyncKind]:
        """The kinds this connector implements, in contract order."""
        methods = {
            SyncKind.CONTENT: "content",
            SyncKind.PERMISSIONS: "permissions",
            SyncKind.MEMBERS: "members",
            SyncKind.RECONCILE: "listing",
        }
        return [
            kind
            for kind, method in methods.items()
            if kind is SyncKind.CONTENT or getattr(cls, method) is not getattr(Connector, method)
        ]

    def run(self, kind: SyncKind, cursor: str | None) -> Iterator[Batch]:
        """Dispatch one sync kind."""
        methods: dict[SyncKind, Callable[[str | None], Iterator[Batch]]] = {
            SyncKind.CONTENT: self.content,
            SyncKind.PERMISSIONS: self.permissions,
            SyncKind.MEMBERS: self.members,
            SyncKind.RECONCILE: self.listing,
        }
        return methods[SyncKind(kind)](cursor)


@dataclass(frozen=True)
class EncodedChange:
    """One document change as `ContentBatcher.encode` built and checked it."""

    change: Upsert | Delete
    rows: pa.RecordBatch
    #: Its `batch_weight`: what it adds, at most, to a batch with other changes.
    weight: int

    @property
    def root(self) -> str:
        """The root ID its row holds: what a batch may hold once."""
        return self.rows.column("root_id")[0].as_py()


class ContentBatcher:
    """Packs document changes into content batches within `limits.max_rows`
    rows (or the fewer `max_rows`) and `limits.max_bytes` bytes. A change is
    encoded and checked once, by `encode`; a batch joins the encoded rows and
    checks only their schema and nulls. A root appears once per batch. A
    later change of a pending root replaces the earlier one in its place when
    neither is ordered (`revision_order`, `expected_prior_revision`), so the
    batch hands over the root's latest change. Otherwise it starts the next
    batch, so every ordered change reaches fyrr in its order.

    For each change: `encode` it; when it is `oversized` alone, encode the
    connector's own quarantine marker instead; `take` the pending batch when
    the change does not `fit` beside it; `add` it; `take` again when the
    batcher is `full`; at the end, `take` what is left."""

    def __init__(self, limits: Limits, *, max_rows: int | None = None) -> None:
        self._max_bytes = limits.max_bytes
        self._max_rows = min(limits.max_rows, max_rows or limits.max_rows)
        self._pending: dict[str, EncodedChange] = {}
        self._bytes = 0

    @staticmethod
    def encode(change: Upsert | Delete) -> EncodedChange:
        """The change's row, built and checked against the contract."""
        rows = document_changes([change])
        return EncodedChange(change, rows, batch_weight(rows))

    def oversized(self, encoded: EncodedChange) -> bool:
        """Whether a change's row alone is over a batch's bytes."""
        return encoded.rows.get_total_buffer_size() > self._max_bytes

    @staticmethod
    def _replaces(earlier: EncodedChange, later: EncodedChange) -> bool:
        """Whether `later` takes the place of `earlier`, of the same root:
        neither is ordered, so the later one alone is the root's state."""
        return not any(
            change.revision_order is not None or change.expected_prior_revision is not None
            for change in (earlier.change, later.change)
        )

    def fits(self, encoded: EncodedChange) -> bool:
        """Whether the change can join the pending ones: a row is free, or it
        replaces the pending change of its root; and the sum of their weights,
        which bounds the joined batch, stays within the bytes. Alone, its own
        row is the batch. An ordered change of a pending root does not fit."""
        earlier = self._pending.get(encoded.root)
        if earlier is not None and not self._replaces(earlier, encoded):
            return False
        if earlier is None and len(self._pending) >= self._max_rows:
            return False
        others = self._bytes - (earlier.weight if earlier else 0)
        return others == 0 or others + encoded.weight <= self._max_bytes

    def add(self, encoded: EncodedChange) -> None:
        """Adds the change to the pending ones; one of a pending root replaces
        it in its place."""
        if self.oversized(encoded):
            raise ContractViolation("a document change exceeds limits.max_bytes alone")
        earlier = self._pending.get(encoded.root)
        if earlier is not None:
            if not self._replaces(earlier, encoded):
                raise ContractViolation(
                    "an ordered change of a pending root: take the pending batch first"
                )
            self._bytes -= earlier.weight
        self._pending[encoded.root] = encoded
        self._bytes += encoded.weight

    @property
    def full(self) -> bool:
        """Whether the pending changes take every row of a batch."""
        return len(self._pending) >= self._max_rows

    def __len__(self) -> int:
        return len(self._pending)

    def take(self) -> tuple[list[Upsert | Delete], pa.RecordBatch]:
        """The pending changes, in order, and their batch; none are left pending."""
        pending = list(self._pending.values())
        self._pending.clear()
        self._bytes = 0
        return [e.change for e in pending], join_document_changes([e.rows for e in pending])
