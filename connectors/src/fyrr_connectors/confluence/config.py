"""Confluence Cloud tenant and explicit space IDs."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting
from ..jira.members import account_id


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
    spaces: list[int] = setting(description="Numeric space IDs", min_items=1, max_items=256)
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

    def __post_init__(self):
        if len({s.id for s in self.space_names}) != len(self.space_names) or any(
            s.id not in self.spaces or not s.name.strip() or len(s.name.encode()) > 384
            for s in self.space_names
        ):
            raise ConfigError("scope.space_names", "expected one name per selected space ID")
        try:
            accounts = {account_id(key) for key in self.account_ids}
        except ValueError:
            raise ConfigError("scope.account_ids", "expected Atlassian account IDs") from None
        if len(accounts) != len(self.account_ids):
            raise ConfigError("scope.account_ids", "expected unique Atlassian account IDs")
        if len(set(self.spaces)) != len(self.spaces) or any(
            not 0 < space < 2**63 for space in self.spaces
        ):
            raise ConfigError("scope.spaces", "space IDs must be positive and unique")
