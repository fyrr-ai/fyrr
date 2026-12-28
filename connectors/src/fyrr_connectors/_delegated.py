"""Intersect complete per-principal reads with the primary and indexed revisions."""

import base64
import hashlib
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from functools import partial
from itertools import count, islice
from typing import Self

from . import _snapshot
from ._profiles import Principal
from ._snapshot import MAX_KNOWN, Document, File, Grant, SyncedSnapshot
from .arrow import Delete, Upsert, document_changes
from .config import ConfigError, ConfigModel, Secret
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
        "document_limit",
        "request_limit",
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
            if key not in ("profiles", "app", "role") and not isinstance(value, Secret)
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
        primary = vars(self.context.settings)
        values = list(primary.values())
        if isinstance(login := primary.get("app") or primary.get("role"), ConfigModel):
            values.extend(vars(login).values())
        seen = {value.reveal().strip() for value in values if isinstance(value, Secret)}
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
                # Lazy verification combines this probe with any matching
                # profile after the scans, outside the personal error handlers.
                if not self._verify_files:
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


class FileProfiles(DelegatedSnapshot[SettingsT, ScopeT]):
    """Keep the primary session open for files matched by delegated profiles."""

    _primary: ExitStack | None = None
    _read_errors: tuple[type[Exception], ...] = (ValueError,)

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

    def _session(self, resource):
        if self._primary is not None:
            return nullcontext(self._primary.enter_context(resource))
        return resource

    def access(self) -> dict[str, Grant]:
        with ExitStack() as stack:
            self._primary = stack
            self._verify_files = {}
            self._verified: set[str] = set()
            try:
                grants = super().access()
                if self._verify_files:
                    batcher = ContentBatcher(self.context.limits)
                    for root in (grants.keys() | self._verified) & self._verify_files.keys():
                        doc = self._verify_files[root]
                        if root not in grants:
                            doc.read()
                            continue
                        # A shared failure must still stop the pass.
                        change = (
                            self._document_change(doc, published=grants[root].revision)
                            if root in self._verified
                            else self._retry_revision(doc)
                        )
                        if (
                            change is None
                            or change.source_revision != grants[root].revision
                            or batcher.oversized(batcher.encode(change))
                        ):
                            del grants[root]
                return grants
            finally:
                self._primary = self._verify_files = self._primary_reads = None


class DelegatedFiles(FileProfiles[SettingsT, ScopeT]):
    """Distinguish a personal denial from an unreadable file on the primary account."""

    _reconcile_revisions = True
    _scan_failures = frozenset({"invalid_page", "request_limit"})

    def access(self) -> dict[str, Grant]:
        self._primary_reads = {}
        return super().access()


# Two 16-byte stamps, a 12-byte digest of quarantined IDs and at most
# one bit per file fit 100,000 entries in the 16 KiB cursor with Base85.
_BLOCK = 8192
_PREFIX = "files3:"
_MAX_BLOCKS = (_snapshot.MAX_ENTRIES + _BLOCK - 1) // _BLOCK
_NO_QUARANTINES = hashlib.blake2b(digest_size=12).digest()


def _mask(bits: int) -> bytes:
    return bits.to_bytes((bits.bit_length() + 7) // 8, "little")


@dataclass(frozen=True)
class _Proof:
    stamps: bytes = b""
    roots: bytes = b""
    kept: int = 0
    readable: int = 0

    def encode(self) -> str:
        return base64.b85encode(self.stamps + self.roots + _mask(self.kept)).decode()


def _decode(walk: str) -> list[_Proof]:
    if not walk:
        return []
    blocks = [base64.b85decode(part) for part in walk.split(",")]
    if len(blocks) > _MAX_BLOCKS or any(
        len(b) not in (0, 16) and not 28 < len(b) <= 28 + _BLOCK // 8 for b in blocks
    ):
        raise ValueError
    return [_Proof(b[:16], b[16:28], int.from_bytes(b[28:], "little")) for b in blocks]


class CheckpointedFiles(DelegatedFiles[SettingsT, ScopeT]):
    """Resume a folder walk across batches, including files with no published text."""

    def _advance(self, position: int) -> None:
        self._position = position

    def _blocks(
        self,
        known: dict[str, str],
        seen: set[str],
        saved: list[_Proof],
        missing: set[str] | None = None,
    ) -> Iterator[Upsert | tuple[Upsert, Callable[[], None]] | None]:
        docs = self._scan(seen)
        settled: list[_Proof] = []
        for block in count():
            stable = _Proof()
            group: Iterator[Document | File] = islice(docs, _BLOCK)
            digest = hashlib.blake2b(digest_size=16)
            roots = hashlib.blake2b(digest_size=12)
            reported: set[str] = set()
            kept = readable = offset = size = 0
            identified = True
            if block < len(saved) and saved[block].stamps:
                proof = saved[block]
                readable = proof.kept if proof.roots == _NO_QUARANTINES else proof.readable
                # Include every listed file, even if the writer has since
                # published its revision or refused to embed its text.
                buffered: list[File] = []
                for doc in group:
                    size += 1
                    if not isinstance(doc, File):
                        if missing is None and (change := self._listed_change(doc, known, seen)):
                            yield change
                        continue
                    if missing is not None and doc.root_id not in missing:
                        continue
                    buffered.append(doc)
                    bit = 1 << offset
                    if proof.kept & bit and not readable & bit:
                        # A recovered file's published revision can reconstruct
                        # a missing mask. The root digest still has to match.
                        if not proof.readable and self._unchanged(doc, known):
                            readable |= bit
                        else:
                            reported.add(doc.root_id)
                            roots.update(doc.root_id.encode() + b"\0")
                    offset += 1
                    digest.update(doc.stamp(self._fixed_readers, self.context.limits).encode())
                    if digest.digest() == proof.stamps:
                        kept = proof.kept
                        if readable != (1 << offset) - 1:
                            stable = proof
                        identified = not kept or roots.digest() == proof.roots
                        skipped = self._position - block * _BLOCK
                        if not identified:
                            reported.clear()
                        for i, file in enumerate(buffered):
                            position = block * _BLOCK + i + 1
                            if not kept & (1 << i):
                                seen.remove(file.root_id)
                            elif (
                                missing is None
                                and position > self._position
                                and file.root_id not in reported
                            ):
                                # A verified prefix can still need thousands of reads
                                # when the optional mask did not fit. Checkpoint each
                                # replayed row only once its batch contains it.
                                change = self._listed_change(file, known, seen)
                                if change and not change.source_revision.startswith("invalid:"):
                                    readable |= 1 << i
                                    yield change, partial(self._advance, position)
                                elif change:
                                    self._advance(position)
                                    yield None
                        if not identified:
                            # Verify any skipped prefix before extending its digest.
                            # The saved IDs can end before a newly quarantined tail.
                            roots = hashlib.blake2b(digest_size=12)
                            identified = skipped <= 0
                            for i, file in enumerate(buffered):
                                if kept & ~readable & (1 << i):
                                    roots.update(file.root_id.encode() + b"\0")
                                if not identified and i + 1 >= skipped:
                                    identified = roots.digest() == proof.roots
                            if identified:
                                stable = replace(proof, roots=roots.digest(), readable=readable)
                        break
                else:
                    # An edit forces fresh reads. If the same roots are still
                    # quarantined, do not report those incidents again.
                    if roots.digest() != proof.roots:
                        reported.clear()
                    digest = hashlib.blake2b(digest_size=16)
                    roots = hashlib.blake2b(digest_size=12)
                    readable = offset = 0
                    saved[block] = _Proof()
                    size -= len(buffered)
                    group = iter(buffered)
            for doc in group:
                size += 1
                if missing is not None and doc.root_id not in missing:
                    continue
                change = self._listed_change(doc, known, seen)
                if not isinstance(doc, File) or block >= _MAX_BLOCKS:
                    if change and missing is None:
                        yield change
                    continue
                # One bit distinguishes a blank from a retained document.
                # Only a blank can become a candidate for confirmed deletion.
                invalid = change and change.source_revision.startswith("invalid:")
                if missing is None and doc.root_id in seen:
                    kept |= 1 << offset
                    if invalid:
                        roots.update(doc.root_id.encode() + b"\0")
                    else:
                        readable |= 1 << offset
                if missing is not None and doc.root_id in seen:
                    continue
                if change:
                    stamp = change.source_revision.partition(":")[2]
                elif doc.root_id in seen:
                    stamp = known[doc.root_id].partition(":")[2]
                else:
                    stamp = doc.stamp(self._fixed_readers, self.context.limits)
                digest.update(stamp.encode())
                offset += 1
                if not change and doc.root_id in seen:
                    continue
                if missing is None:
                    # The saved digest bounds this position until the row is added.
                    self._advance(block * _BLOCK + offset)
                if block >= len(saved):
                    saved.extend([_Proof()] * (block + 1 - len(saved)))
                root_digest = roots.digest() if identified else proof.roots
                updated = _Proof(digest.digest(), root_digest if kept else b"", kept, readable)
                if invalid or doc.root_id not in seen:
                    stable = updated
                if change and missing is None and (not invalid or doc.root_id not in reported):
                    yield change, partial(saved.__setitem__, block, updated)
                else:
                    saved[block] = updated
                    yield None
            # A readable tail needs a checkpoint only during an interrupted
            # walk. Its removal must not invalidate earlier blank files.
            if stable.stamps:
                settled.extend([_Proof()] * (block - len(settled)))
                settled.append(stable)
            if size < _BLOCK:
                saved[:] = settled
                self._position = 0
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
        self._position = 0
        if cursor and cursor.startswith(_PREFIX):
            try:
                a, b, state, *masks = cursor.removeprefix(_PREFIX).split(":")
                first, second = _decode(a), _decode(b)
                for i, mask in enumerate(masks):
                    raw = base64.b85decode(mask)
                    if i >= len(first) or len(raw) > _BLOCK // 8:
                        raise ValueError
                    first[i] = replace(first[i], readable=int.from_bytes(raw, "little"))
                if not state.isdecimal() or int(state) > _snapshot.MAX_ENTRIES:
                    raise ValueError
                self._position = int(state)
            except ValueError:
                first, second = [], []

        def checkpoint() -> str:
            saved = (
                _PREFIX
                + ":".join(",".join(p.encode() for p in walk) for walk in (first, second))
                + f":{self._position}"
            )
            # The retained mask is sufficient to resume. In mixed blocks
            # optional positions help distinguish quarantines from refusals.
            masks = [
                base64.b85encode(_mask(p.readable)).decode() if p.readable != p.kept else ""
                for p in first
            ]
            extra = (":" + ":".join(masks)).rstrip(":")
            return saved + extra if len(saved) + len(extra) <= MAX_CURSOR_BYTES else saved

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
                self._batches(self._blocks(known, seen, first), batcher),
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
                if str(error) == "request_limit":
                    yield from save_progress()
                raise
            finally:
                self._primary = None
        yield from save_progress()
