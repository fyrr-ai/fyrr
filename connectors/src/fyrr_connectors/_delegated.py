"""Intersect complete per-principal reads with the primary and indexed revisions."""

import base64
import hashlib
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from functools import partial
from itertools import chain, count, islice
from typing import Self

from . import _snapshot
from ._profiles import Principal
from ._snapshot import MAX_KNOWN, Document, File, Grant, SyncedSnapshot
from .arrow import Delete, Upsert, document_changes
from .config import ConfigError, Secret
from .connector import ContentBatch, ContentBatcher, ScopeT, SettingsT, _scan_batches
from .validate import MAX_CURSOR_BYTES


class PublicSnapshot(SyncedSnapshot[SettingsT, ScopeT]):
    """The source exposes one identity, an anonymous visitor."""

    def access(self) -> dict[str, Grant]:
        return anonymous_access(self)


def anonymous_access(source: SyncedSnapshot) -> dict[str, Grant]:
    # A login page or a failed anonymous read proves no public access.
    try:
        visible = source._access_revisions()
    except ValueError:
        return {}
    readers = (f"usr:public:{source.context.source_id}",)
    return {root: Grant(revision, readers) for root, revision in visible.items()}


# A profile can exhaust the download budget or hit an outage even when the
# primary account only needs the listing. Neither result proves a revocation.
FILE_SCAN_FAILURES = frozenset(
    {
        "invalid_page",
        "invalid_snapshot",
        "response_limit",
        "transport_failure",
        "transient_failure",
        "rate_header_invalid",
        "rate_limited",
    }
)


@dataclass
class _CheckPrimary(Exception):
    read: Callable[[], bytes | None]


class DelegatedSnapshot(SyncedSnapshot[SettingsT, ScopeT]):
    _scan_failures: frozenset[str] = frozenset()

    def _delegate(self, profile: Principal) -> Self:
        primary = self.context.settings
        # Never let a profile inherit the primary account's credentials.
        data = {
            key: value
            for key, value in vars(primary).items()
            if key != "profiles" and not isinstance(value, Secret)
        }
        data.update(vars(profile))
        del data["user_id"]
        settings = type(primary).parse(
            {
                key: {"env": val.env} if isinstance(val, Secret) else val
                for key, val in data.items()
                if val is not None
            }
        )
        return type(self)(replace(self.context, settings=settings))

    def _personal_download(self, doc: File) -> bytes | None:
        return doc.download(self.context.limits.document_max_bytes)

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        delegate = self._delegate(profile)
        limits = self.context.limits
        visible = set()
        # A failed page or personal download invalidates all results for this profile.
        for doc in delegate._scan(set()):
            if doc.root_id not in current:
                continue
            if isinstance(doc, File) and not doc.legacy(current[doc.root_id]):
                data = self._personal_download(doc)
                if data is None:
                    continue
                revision = doc.revision(data, (), limits)
            else:
                change = delegate._document_change(doc, legacy=True)
                if change is None:
                    continue
                revision = change.source_revision
            if current[doc.root_id] == revision:
                visible.add(doc.root_id)
        return visible

    def _reader(self, profile: Principal) -> str:
        return f"usr:profile:{self.context.source_id}:{profile.user_id}"

    def access(self) -> dict[str, Grant]:
        profiles: list[Principal] = vars(self.context.settings)["profiles"]
        if not profiles:
            return {}
        # Distinct environment references can still hold the same credential.
        # HTTP recipients can ignore whitespace at the edges of a bearer token.
        seen = {
            value.reveal().strip()
            for value in vars(self.context.settings).values()
            if isinstance(value, Secret)
        }
        configured = []
        for profile in profiles:
            try:
                tokens = {
                    v.reveal().strip() for v in vars(profile).values() if isinstance(v, Secret)
                }
            except ConfigError:
                continue
            if seen & tokens:
                raise ConfigError("settings.profiles", "use a dedicated token for each account")
            seen.update(tokens)
            configured.append(profile)
        current = self._access_revisions()
        grants: dict[str, list[str]] = defaultdict(list)
        for profile in configured:
            try:
                visible = self._visible(profile, current)
            except _CheckPrimary as probe:
                # A primary failure must escape the personal error handlers.
                probe.read()
                continue
            except ValueError as error:
                if str(error) in self._scan_failures:
                    raise
                # Bad credentials or an unusable personal path exclude only this reader.
                continue
            reader = self._reader(profile)
            for root in visible:
                grants[root].append(reader)
        return {root: Grant(current[root], tuple(sorted(users))) for root, users in grants.items()}


# Two 16-byte stamps, a 12-byte digest of quarantined IDs and at most
# one bit per file fit 100,000 entries in the 16 KiB cursor with Base85.
_BLOCK = 8192
_PREFIX = "files2:"
_MAX_BLOCKS = (_snapshot.MAX_ENTRIES + _BLOCK - 1) // _BLOCK
_MAX_HINTS = 128


def _hint(stamp: str) -> bytes:
    # Every file revision ends in its listing stamp. A hit only causes a read.
    return bytes.fromhex(stamp[-16:])


@dataclass(frozen=True)
class _Proof:
    stamps: bytes = b""
    roots: bytes = b""
    invalid: int = 0

    def encode(self) -> str:
        mask = self.invalid.to_bytes((self.invalid.bit_length() + 7) // 8, "little")
        return base64.b85encode(self.stamps + self.roots + mask).decode()


def _decode(walk: str) -> list[_Proof]:
    if not walk:
        return []
    blocks = [base64.b85decode(part) for part in walk.split(",")]
    if len(blocks) > _MAX_BLOCKS or any(
        len(b) not in (0, 16) and not 28 < len(b) <= 28 + _BLOCK // 8 for b in blocks
    ):
        raise ValueError
    return [_Proof(b[:16], b[16:28], int.from_bytes(b[28:], "little")) for b in blocks]


class DelegatedFiles(DelegatedSnapshot[SettingsT, ScopeT]):
    """Distinguish a personal denial from an unreadable file on the primary account."""

    _reconcile_revisions = True
    _scan_failures = frozenset({"invalid_page"})
    _primary: ExitStack | None = None
    _read_errors: tuple[type[Exception], ...] = (ValueError,)

    def _session(self, resource):
        # Profiles and the last buffered block can read files after the listing closes.
        if self._primary is not None:
            return nullcontext(self._primary.enter_context(resource))
        return resource

    def _blocks(
        self,
        known: dict[str, str],
        seen: set[str],
        saved: list[_Proof],
        missing: set[str] | None = None,
        *,
        retry: dict[bytes, None] | None = None,
        readable: dict[bytes, None] | None = None,
    ) -> Iterator[Upsert | tuple[Upsert, Callable[[], None]] | None]:
        docs = self._scan(seen)
        for block in count():
            group: Iterator[Document | File] = islice(docs, _BLOCK)
            digest = hashlib.blake2b(digest_size=16)
            roots = hashlib.blake2b(digest_size=12)
            reported: set[str] = set()
            invalid = offset = size = 0
            if block < len(saved) and saved[block].stamps:
                proof = saved[block]
                invalid = proof.invalid
                # A request limit can cut a block short. Find the exact prefix
                # of files without durable upserts before reusing any of it.
                buffered: list[File] = []
                separate: list[File] = []
                for doc in group:
                    size += 1
                    if not isinstance(doc, File):
                        # Stream SharePoint pages without buffering their text.
                        if missing is None and (change := self._listed_change(doc, known, seen)):
                            yield change
                        continue
                    if missing is not None and doc.root_id not in missing:
                        continue
                    if self._unchanged(doc, known):
                        continue
                    stamp = doc.stamp(self._fixed_readers, self.context.limits)
                    if retry and _hint(stamp) in retry:
                        # A writer-side refusal leaves no durable revision.
                        # A hint can only force a read, never authorize a skip.
                        separate.append(doc)
                        continue
                    buffered.append(doc)
                    if invalid & (1 << offset):
                        reported.add(doc.root_id)
                        roots.update(doc.root_id.encode() + b"\0")
                    offset += 1
                    digest.update(stamp.encode())
                    if digest.digest() == proof.stamps:
                        seen.difference_update(
                            d.root_id for d in buffered if d.root_id not in reported
                        )
                        break
                else:
                    # An edit forces fresh reads. If the same roots are still
                    # quarantined, do not report those incidents again.
                    if roots.digest() != proof.roots:
                        reported.clear()
                    digest = hashlib.blake2b(digest_size=16)
                    roots = hashlib.blake2b(digest_size=12)
                    invalid = offset = 0
                    saved[block] = _Proof()
                    size -= len(buffered)
                    group = iter(buffered)
                if separate:
                    size -= len(separate)
                    group = chain(separate, group)
            for doc in group:
                size += 1
                if missing is not None and doc.root_id not in missing:
                    continue
                change = self._listed_change(doc, known, seen)
                if not isinstance(doc, File) or block >= _MAX_BLOCKS:
                    if change and missing is None:
                        yield change
                    continue
                quarantined = (
                    change and missing is None and change.source_revision.startswith("invalid:")
                )
                if change and missing is None and not quarantined:
                    if readable is not None and len(readable) < _MAX_HINTS:
                        readable[_hint(change.source_revision)] = None
                    yield change
                # A quarantine preserves the last good revision. Only a
                # blank file can become a candidate for confirmed deletion.
                if doc.root_id not in seen or quarantined:
                    digest.update(doc.stamp(self._fixed_readers, self.context.limits).encode())
                    if quarantined:
                        invalid |= 1 << offset
                        roots.update(doc.root_id.encode() + b"\0")
                    offset += 1
                    if block >= len(saved):
                        saved.extend([_Proof()] * (block + 1 - len(saved)))
                    updated = _Proof(digest.digest(), roots.digest() if invalid else b"", invalid)
                    if change and doc.root_id not in reported:
                        yield change, partial(saved.__setitem__, block, updated)
                    else:
                        saved[block] = updated
                        yield None
            if size < _BLOCK:
                del saved[block + 1 :]
                while saved and not saved[-1].stamps:
                    saved.pop()
                return

    def _confirm(
        self, known: dict[str, str], missing: set[str], saved: list[_Proof]
    ) -> Iterator[Delete | None]:
        confirmed: set[str] = set()
        for _ in self._blocks(known, confirmed, saved, missing):
            yield None
        saved.clear()
        for root in self._deletable(missing - confirmed):
            yield Delete(root_id=root)

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if self.context.full:
            yield from super().content(cursor)
            return
        first: list[_Proof] = []
        second: list[_Proof] = []
        retry: dict[bytes, None] = {}
        readable: dict[bytes, None] = {}
        if cursor and cursor.startswith(_PREFIX):
            try:
                a, rest = cursor.removeprefix(_PREFIX).split(":", 1)
                b, _, tail = rest.partition(":")
                first, second = _decode(a), _decode(b)
                raw = base64.b85decode(tail)
                if len(raw) % 8 or len(raw) > 8 * _MAX_HINTS:
                    raise ValueError
                retry = dict.fromkeys(raw[i : i + 8] for i in range(0, len(raw), 8))
            except ValueError:
                first, second = [], []

        def checkpoint() -> str:
            saved = _PREFIX + ":".join(
                ",".join(p.encode() for p in walk) for walk in (first, second)
            )
            # Hints are optional. The two walks and quarantine mask take priority.
            count = min(_MAX_HINTS, (MAX_CURSOR_BYTES - len(saved) - 1) // 10)
            if (readable or retry) and count > 0:
                hints = b"".join(islice(readable | retry, count))
                return saved + ":" + base64.b85encode(hints).decode()
            return saved

        def save_progress() -> Iterator[ContentBatch]:
            if first or second or (cursor and cursor.startswith(_PREFIX)):
                updated = checkpoint()
                if updated != cursor:
                    yield ContentBatch(changes=document_changes([]), cursor=updated)

        def scan() -> Iterator[ContentBatch]:
            started = _snapshot.monotonic()
            known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            seen: set[str] = set()
            batcher = ContentBatcher(self.context.limits)
            yield from _scan_batches(
                self._batches(
                    self._blocks(known, seen, first, retry=retry, readable=readable), batcher
                ),
                batcher,
                cursor,
            )
            if first and (missing := known.keys() - seen):
                # Save before a second walk of similar cost would exceed the
                # batch interval. Quick confirmations carry progress on the delete.
                if _snapshot.monotonic() - started >= _snapshot.BATCH_SECONDS / 2:
                    yield from save_progress()
                yield from self._batches(self._confirm(known, missing, second), batcher)
            else:
                second.clear()
                yield from self._batches(self._deletes(known, seen), batcher)

        with ExitStack() as stack:
            if first or second:
                self._primary = stack
            try:
                for batch in scan():
                    cursor = checkpoint() if first or second else batch.cursor
                    yield replace(batch, cursor=cursor)
            except ValueError as error:
                if str(error) == "invalid_page":
                    yield from save_progress()
                raise
            finally:
                self._primary = None
        yield from save_progress()

    def _personal_download(self, doc: File) -> bytes | None:
        try:
            return super()._personal_download(doc)
        except self._read_errors as error:
            if (
                str(error) not in self._scan_failures
                and self._primary_reads is not None
                and doc.root_id in self._primary_reads
                and doc.root_id not in self._verified
            ):
                self._verified.add(doc.root_id)
                raise _CheckPrimary(self._primary_reads[doc.root_id]) from error
            raise

    def access(self) -> dict[str, Grant]:
        with ExitStack() as stack:
            self._primary = stack
            self._primary_reads = {}
            self._verified: set[str] = set()
            try:
                return super().access()
            finally:
                self._primary = self._primary_reads = None
