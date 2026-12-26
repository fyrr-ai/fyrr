"""Intersect complete per-principal reads with the primary and indexed revisions."""

import hashlib
import re
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from itertools import count, islice
from typing import Self

from ._profiles import Principal
from ._snapshot import Document, File, Grant, SyncedSnapshot
from .arrow import document_changes
from .config import ConfigError, Secret
from .connector import ContentBatch, ScopeT, SettingsT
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


# One SHA-256 digest and a comma per block, under 13 KiB for 100,000 files.
_BLANK_BLOCK = 512
_BLANK_PREFIX = "blank:"
_MAX_BLOCKS = (MAX_CURSOR_BYTES - len(_BLANK_PREFIX)) // 65


class DelegatedFiles(DelegatedSnapshot[SettingsT, ScopeT]):
    """Distinguish a personal denial from an unreadable file on the primary account."""

    _reconcile_revisions = True
    _scan_failures = frozenset({"invalid_page"})
    _primary: ExitStack | None = None
    _blanks: list[str] | None = None
    _read_errors: tuple[type[Exception], ...] = (ValueError,)

    def _session(self, resource):
        # Profiles and the last buffered block can read files after the listing closes.
        if self._primary is not None:
            return nullcontext(self._primary.enter_context(resource))
        return resource

    def _roots(self, known: dict[str, str]) -> set[str]:
        if self._blanks:
            # The second walk can only delete indexed files. Downloading new
            # blank files again could exhaust the budget before confirmation.
            return self._walk(lambda: known, indexed_only=True)
        return super()._roots(known)

    def _digest(self, files: list[File]) -> str:
        digest = hashlib.sha256()
        for file in files:
            digest.update(file.stamp(self._fixed_readers, self.context.limits).encode())
        return digest.hexdigest()

    def _content_docs(self, known: dict[str, str], seen: set[str]) -> Iterator[Document | File]:
        docs = self._scan(seen)
        if self._blanks is None:
            yield from docs
            return
        # A blank file has no indexed revision. Group by listing position,
        # but hash only unindexed blanks so a retry can skip a mixed block.
        for block in count():
            group: Iterator[Document | File] = islice(docs, _BLANK_BLOCK)
            if block < len(self._blanks) and self._blanks[block]:
                # Buffer only groups with a prior proof. An edit, move or
                # shortening invalidates the group before we skip any file.
                buffered = list(group)
                if not buffered:
                    return
                candidates = [d for d in buffered if isinstance(d, File) and d.root_id not in known]
                if self._digest(candidates) == self._blanks[block]:
                    for doc in buffered:
                        if not isinstance(doc, File) or doc.root_id in known:
                            yield doc
                    continue
                group = iter(buffered)
            blanks = []
            size = 0
            for doc in group:
                size += 1
                yield doc
                # _upserts removes a listed root from seen only for blank text.
                if isinstance(doc, File) and doc.root_id not in known and doc.root_id not in seen:
                    blanks.append(doc)
            if blanks and block < _MAX_BLOCKS:
                self._blanks.extend([""] * (block + 1 - len(self._blanks)))
                self._blanks[block] = self._digest(blanks)
            if size < _BLANK_BLOCK:
                return

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if self.context.full:
            yield from super().content(cursor)
            return
        self._blanks = []
        if cursor and cursor.startswith(_BLANK_PREFIX):
            saved = cursor.removeprefix(_BLANK_PREFIX).split(",")
            if len(saved) <= _MAX_BLOCKS and all(
                not s or re.fullmatch("[a-f0-9]{64}", s) for s in saved
            ):
                self._blanks = saved
        with ExitStack() as stack:
            if self._blanks:
                self._primary = stack
            try:
                for batch in super().content(cursor):
                    if self._blanks:
                        cursor = _BLANK_PREFIX + ",".join(self._blanks)
                        batch = replace(batch, cursor=cursor)
                    yield batch
            except ValueError as error:
                if str(error) == "invalid_page" and self._blanks:
                    checkpoint = _BLANK_PREFIX + ",".join(self._blanks)
                    if checkpoint != cursor:
                        yield ContentBatch(changes=document_changes([]), cursor=checkpoint)
                raise
            finally:
                self._primary = self._blanks = None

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
