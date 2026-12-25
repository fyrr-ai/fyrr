"""Intersect complete per-principal reads with the primary and indexed revisions."""

from collections import defaultdict
from collections.abc import Callable
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from typing import Self

from ._profiles import Principal
from ._snapshot import File, Grant, SyncedSnapshot
from .config import ConfigError, Secret
from .connector import ScopeT, SettingsT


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
    read: Callable[[], bytes]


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


class DelegatedFiles(DelegatedSnapshot[SettingsT, ScopeT]):
    """Distinguish a personal denial from an unreadable file on the primary account."""

    _reconcile_revisions = True
    _scan_failures = frozenset({"invalid_page"})
    _primary: ExitStack | None = None
    _read_errors: tuple[type[Exception], ...] = (ValueError,)

    def _session(self, resource):
        # Keep the primary account's conditional reads usable until the profiles finish.
        if self._primary is not None:
            return nullcontext(self._primary.enter_context(resource))
        return resource

    def _confirmed_access(self) -> tuple[set[str], dict[str, Grant]]:
        self._verified: set[str] = set()
        return super()._confirmed_access()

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
            try:
                return super().access()
            finally:
                self._primary = self._primary_reads = None
