"""The connector API: one method per sync kind, each yielding contract batches.

fyrr runs one sync kind of one source per call, in the source's own process.
It passes the last durable cursor (`None` for a first or reset sync);
every yielded batch carries the opaque cursor *after* it, which fyrr stores
once the batch's envelope is durable. A connector keeps no other
state. A document never spans batches; keep each content batch
within `context.limits`.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from typing import TYPE_CHECKING, ClassVar, Generic, TypeVar
from uuid import uuid4

from .arrow import Delete, Upsert, batch_weight, document_changes, join_document_changes
from .config import ConfigModel, NoConfig
from .validate import MAX_READERS, ContractViolation

if TYPE_CHECKING:
    import pyarrow as pa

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
    #: Preparation budget after envelope overhead, and bytes per chunk including
    #: vectors. Older writers do not supply these bounds.
    change_max_bytes: int = 0
    record_bytes: int = 0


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
    #: Permission and member scans also see revisions retained after a content purge.
    next_revisions: Callable[[], list[tuple[str, str]]] | None = None
    #: The writer requested a fresh read even when the listed version is unchanged.
    full: bool = False
    #: Other kinds' cursors for Linear team bindings or pending file downloads.
    related_cursors: tuple[str, ...] = ()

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


# A local part and a domain of printable ASCII (0x21-0x7E) around one `@`.
_CORPORATE_EMAIL = re.compile(r"([\x21-\x3f\x41-\x7e]+)@([\x21-\x3f\x41-\x7e]+)")


def _plain(address: object) -> re.Match[str] | None:
    """The local part and domain of `address` if it is one address of at most
    320 bytes of plain ASCII: a local part and a domain without spaces,
    control or formatting characters, and no scheme (no `:` in the local
    part, as in `mailto:`)."""
    if not isinstance(address, str) or not address.isascii() or len(address) > 320:
        return None
    parts = _CORPORATE_EMAIL.fullmatch(address)
    return parts if parts is not None and ":" not in parts[1] else None


def plain_address(address: object) -> bool:
    """Whether `address` is one plain address (`_plain`)."""
    return _plain(address) is not None


def corporate_email(address: object, domains: Collection[str]) -> bool:
    """Whether a source may report `address` as `VERIFIED_CORPORATE`: a plain
    address whose domain, in ASCII lowercase, is one of `domains` (lowercase).
    Any other address is unverified and is not reported, as one with an empty
    local part is not."""
    parts = _plain(address)
    return parts is not None and parts[2].lower() in domains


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
        self._unread_parts: dict[str, str] = {}

    def _unread_counts(self) -> dict[str, int]:
        return dict(Counter(self._unread_parts.values()))

    _too_large = 0
    _unsupported_type = 0

    def _without_text(self) -> int:
        """Files without text in this content read or omitted from its listing."""
        return 0

    def _check(self) -> Iterator[int]:
        """Cumulative counts of verified scope entries, without reading content."""
        raise NotImplementedError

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
        an entry that fits only as final is the last. An entry that fits no
        earlier part alone takes every entry left with it into the final part,
        if they fit it, reading at most one part's entries more.
        `make(..., last=True)`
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
            if estimate > limit and size(make(pending, part, True)) > limit:
                # Not even alone as the final part: more entries could only add to
                # it, so none is read before the refusal.
                raise ContractViolation("an entry exceeds limits.max_bytes alone")
            if estimate > limit and not is_last():
                # Too long for an earlier part, as a resume's start cursor that is
                # longer than the cursors this splitter emits can make it: the
                # entries left may still all fit the final part together.
                while len(pending) <= width and (pulled := pull()):
                    pending.extend(pulled)
                if len(pending) > width or size(make(pending, part, True)) > limit:
                    raise ContractViolation("an entry exceeds limits.max_bytes alone")
                yield make(pending, part, True)
                return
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
        self,
        cursor: str | None,
        roots: Iterable[str],
        complete: Callable[[], bool],
        suffix: str = "",
    ) -> Iterator[ListingBatch]:
        """Cut the root IDs a `listing(cursor)` found into parts under one new
        listing ID, each within `limits.max_rows` IDs and `limits.max_bytes`
        (`split_batches`). `roots` is read lazily, so a listing streams.
        `complete` is called once `roots` is exhausted and says whether the
        listing saw every document in scope. Every cursor ends in `suffix`."""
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
                cursor=f"{listing_id}:{part}{suffix}",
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
    checks only their schema and nulls. A root appears once per batch: a
    change of a root already pending starts the next batch, so every change
    reaches fyrr in its order.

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

    def fits(self, encoded: EncodedChange) -> bool:
        """Whether the change can join the pending ones: its root is not
        pending, and the sum of their weights, which bounds the joined batch,
        stays within the bytes. Alone, its own row is the batch."""
        if not self._pending:
            return True
        if encoded.root in self._pending:
            return False
        return self._bytes + encoded.weight <= self._max_bytes

    def add(self, encoded: EncodedChange) -> None:
        """Adds the change to the pending ones."""
        if self.oversized(encoded):
            raise ContractViolation("a document change exceeds limits.max_bytes alone")
        if encoded.root in self._pending:
            raise ContractViolation("a root appears once per batch: take the pending batch first")
        self._pending[encoded.root] = encoded
        self._bytes += encoded.weight

    @property
    def full(self) -> bool:
        """Whether the pending changes take every row of a batch."""
        return len(self._pending) >= self._max_rows

    def __len__(self) -> int:
        return len(self._pending)

    def _pending_upserts(self, exclude: Collection[str] = ()) -> pa.RecordBatch | None:
        rows = [
            entry.rows
            for root, entry in self._pending.items()
            if isinstance(entry.change, Upsert) and root not in exclude
        ]
        return join_document_changes(rows) if rows else None

    def take(self) -> tuple[list[Upsert | Delete], pa.RecordBatch]:
        """The pending changes, in order, and their batch; none are left pending."""
        pending = list(self._pending.values())
        self._pending.clear()
        self._bytes = 0
        return [e.change for e in pending], join_document_changes([e.rows for e in pending])


def _scan_batches(
    batches: Iterator[ContentBatch],
    pending: ContentBatcher | Callable[[], Iterable[Upsert | Delete]],
    cursor: str | None,
) -> Iterator[ContentBatch]:
    """On failure hand over only upserts, keeping the last batch's cursor."""
    try:
        for batch in batches:
            cursor = batch.cursor
            yield batch
    except Exception:
        if isinstance(pending, ContentBatcher):
            rows = pending._pending_upserts()
        else:
            upserts = [change for change in pending() if isinstance(change, Upsert)]
            rows = document_changes(upserts) if upserts else None
        if rows is not None:
            yield ContentBatch(changes=rows, cursor=cursor or uuid4().hex)
        raise
