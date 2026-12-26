"""Intersect complete per-principal reads with the primary and indexed revisions."""

import hashlib
import re
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from itertools import count, islice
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


# Two independent walks of 100,000 entries fit in the 16 KiB cursor.
_BLOCK = 416
_PREFIX = "files:"
_MAX_BLOCKS = (MAX_CURSOR_BYTES - len(_PREFIX)) // (2 * 33)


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
        saved: list[str],
        missing: set[str] | None = None,
    ) -> Iterator[Upsert | None]:
        docs = self._scan(seen)
        for block in count():
            group: Iterator[Document | File] = islice(docs, _BLOCK)
            digest = hashlib.blake2b(digest_size=16)
            skip = set()
            if block < len(saved) and saved[block]:
                # A request limit can cut a block short. Find the exact prefix
                # of files without durable upserts before reusing any of it.
                buffered = list(group)
                for doc in buffered:
                    if not isinstance(doc, File) or (
                        missing is not None and doc.root_id not in missing
                    ):
                        continue
                    if self._unchanged(doc, known):
                        continue
                    skip.add(doc.root_id)
                    digest.update(doc.stamp(self._fixed_readers, self.context.limits).encode())
                    if digest.hexdigest() == saved[block]:
                        break
                else:
                    digest = hashlib.blake2b(digest_size=16)
                    skip.clear()
                    saved[block] = ""
                group = iter(buffered)
            advanced = False
            size = 0
            for doc in group:
                size += 1
                if missing is not None and doc.root_id not in missing:
                    continue
                if doc.root_id in skip:
                    seen.remove(doc.root_id)
                    continue
                change = self._listed_change(doc, known, seen)
                if change and missing is None:
                    yield change
                if not isinstance(doc, File) or block >= _MAX_BLOCKS:
                    continue
                # Save an invalid file only after handing its quarantine row
                # to the batcher. It can never confirm a deletion.
                quarantined = (
                    change
                    and doc.root_id not in known
                    and change.source_revision.startswith("invalid:")
                )
                if doc.root_id not in seen or quarantined:
                    digest.update(doc.stamp(self._fixed_readers, self.context.limits).encode())
                    if block >= len(saved):
                        saved.extend([""] * (block + 1 - len(saved)))
                    saved[block] = digest.hexdigest()
                    advanced = True
            if advanced:
                yield None
            if size < _BLOCK:
                del saved[block + 1 :]
                while saved and not saved[-1]:
                    saved.pop()
                return

    def _confirm(
        self, known: dict[str, str], missing: set[str], saved: list[str]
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
        first: list[str] = []
        second: list[str] = []
        if cursor and cursor.startswith(_PREFIX):
            walks = [
                part.split(",") if part else [] for part in cursor.removeprefix(_PREFIX).split(":")
            ]
            if len(walks) == 2 and all(
                len(walk) <= _MAX_BLOCKS
                and all(not s or re.fullmatch("[a-f0-9]{32}", s) for s in walk)
                for walk in walks
            ):
                first, second = walks

        def checkpoint() -> str:
            return _PREFIX + ",".join(first) + ":" + ",".join(second)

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
                self._batches(self._blocks(known, seen, first), batcher), batcher, cursor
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
