"""Intersect complete per-principal reads with the primary and indexed revisions."""

from collections import defaultdict
from dataclasses import replace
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

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        delegate = self._delegate(profile)
        limits = self.context.limits
        visible = set()
        # A failed page or personal download invalidates all results for this profile.
        for doc in delegate._scan(set()):
            if doc.root_id not in current:
                continue
            if isinstance(doc, File) and not doc.legacy(current[doc.root_id]):
                data = doc.download(limits.document_max_bytes)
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
            except ValueError as error:
                if str(error) in self._scan_failures:
                    raise
                # Bad credentials or an unusable personal path exclude only this reader.
                continue
            reader = self._reader(profile)
            for root in visible:
                grants[root].append(reader)
        return {root: Grant(current[root], tuple(sorted(users))) for root, users in grants.items()}
