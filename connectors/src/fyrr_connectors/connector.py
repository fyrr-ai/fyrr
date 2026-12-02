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
        later one at the cursor of the batch before it. `entries` is read
        lazily, one entry ahead; `make` gets `last=True` only once `entries` is
        exhausted, for the final batch. Raises `ContractViolation` for a batch
        that cannot fit, such as an entry too large alone."""
        from .runtime import header_bytes

        width = max(1, min(self.context.limits.max_rows, MAX_READERS))
        limit = self.context.limits.max_bytes

        def size(batch: BatchT) -> int:
            return header_bytes(self.context.source_id, kind, cursor, batch)

        def fits(bytes_: int) -> None:
            if bytes_ > limit:
                raise ContractViolation("a batch exceeds limits.max_bytes even with a single entry")

        def flagged() -> Iterator[tuple[EntryT, bool]]:
            """Each entry and whether it is the final one."""
            items = iter(entries)
            for current in items:
                for following in items:
                    yield current, False
                    current = following
                yield current, True

        part = 0
        pending: list[EntryT] = []
        empty = estimate = size(make([], part, False))
        for entry, last in flagged():
            if not pending:
                estimate = size(make([entry], part, last))
                fits(estimate)
                pending.append(entry)
                continue
            # An upper bound: each entry adds its JSON and at most one ", ".
            grown = estimate + size(make([entry], part, False)) - empty + 2
            if grown > limit and len(pending) < width:
                grown = size(make([*pending, entry], part, last))
            if grown <= limit and len(pending) < width:
                pending.append(entry)
                estimate = grown
                continue
            batch = make(pending, part, False)
            yield batch
            cursor, part = batch.cursor, part + 1
            empty = size(make([], part, False))
            estimate = size(make([entry], part, last))
            fits(estimate)
            pending = [entry]
        batch = make(pending, part, True)
        fits(size(batch))
        yield batch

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
        return self.split_batches(
            SyncKind.RECONCILE,
            cursor,
            roots,
            lambda ids, part, last: ListingBatch(
                listing_id=listing_id,
                part=part,
                last=last,
                complete=last and complete(),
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
