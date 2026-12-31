"""Confluence Cloud tenant and space selection."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting
from ..jira.members import account_id

_SPACE_KEY = re.compile(r"~?[a-zA-Z0-9_.:-]{1,255}")


def valid_space_key(key: str, *, personal: bool) -> bool:
    # Migrated personal keys can contain email addresses, spaces and Unicode.
    if personal:
        return bool(key) and key.isprintable()
    return _SPACE_KEY.fullmatch(key) is not None


class Settings(ConfigModel):
    site_url: str = setting(
        description="Canonical Confluence Cloud origin without /wiki",
        pattern=r"^https://[a-z0-9][a-z0-9-]{0,62}\.atlassian\.net$",
    )
    cloud_id: str = setting(
        description="Atlassian Cloud UUID",
        pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$",
    )
    api_token: Secret = secret(description="Scoped service-account API token environment reference")
    api_endpoint: str = setting(
        description="Cloud gateway, trusted proxy or loopback test origin",
        default="https://api.atlassian.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        for field in ("site_url", "cloud_id", "api_endpoint"):
            if any(c.isspace() for c in getattr(self, field)):
                raise ConfigError(f"settings.{field}", "unexpected whitespace")


class SpaceName(ConfigModel):
    id: int = setting(description="Numeric space ID")
    name: str = setting(description="Space name for search")


class Scope(ConfigModel):
    spaces: list[int] | None = setting(
        description="Numeric space IDs", min_items=1, max_items=256, default=None
    )
    space_keys: tuple[str, ...] | None = setting(
        description="Exact space keys or * for all current team spaces", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Space keys to omit from space_keys", min_items=1, default=None
    )
    space_names: list[SpaceName] = setting(
        description="Names for selected spaces", default_factory=list, max_items=256
    )
    comments: bool = setting(description="Include footer comments and replies", default=False)
    include_attachments: bool = setting(
        default=False, description="Extract text from page attachments with the documents extra"
    )

    account_ids: list[str] = setting(
        description="Atlassian accounts whose page read permissions to check in sync mode",
        default_factory=list,
        max_items=64,
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["spaces"]}, {"required": ["space_keys"]}],
            "dependentRequired": {"exclude": ["space_keys"], "space_names": ["spaces"]},
        }

    def __post_init__(self):
        if (self.spaces is None) == (self.space_keys is None):
            raise ConfigError("scope", "set exactly one of spaces or space_keys")
        if self.exclude and not self.space_keys:
            raise ConfigError("scope.exclude", "requires space_keys")
        for field, keys in (("space_keys", self.space_keys), ("exclude", self.exclude)):
            if not keys or (field == "space_keys" and keys == ("*",)):
                continue
            if len(keys) != len(set(keys)) or any(
                not valid_space_key(k, personal=k.startswith("~")) for k in keys
            ):
                raise ConfigError(f"scope.{field}", "expected unique space keys")
        if self.space_keys and not set(self.space_keys) - set(self.exclude or ()):
            raise ConfigError("scope.exclude", "must leave at least one space")
        spaces = self.spaces or []
        if len({s.id for s in self.space_names}) != len(self.space_names) or any(
            s.id not in spaces or not s.name.strip() or len(s.name.encode()) > 384
            for s in self.space_names
        ):
            raise ConfigError("scope.space_names", "expected one name per selected space ID")
        try:
            accounts = {account_id(key) for key in self.account_ids}
        except ValueError:
            raise ConfigError("scope.account_ids", "expected Atlassian account IDs") from None
        if len(accounts) != len(self.account_ids):
            raise ConfigError("scope.account_ids", "expected unique Atlassian account IDs")
        if len(set(spaces)) != len(spaces) or any(not 0 < space < 2**63 for space in spaces):
            raise ConfigError("scope.spaces", "space IDs must be positive and unique")
