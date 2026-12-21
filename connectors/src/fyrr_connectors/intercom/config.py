"""Published articles from one Intercom Help Center collection."""

from .._profiles import Principal
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    profiles: list[Principal] = setting(
        description="Local readers of public articles, each identified by user_id",
        default_factory=list,
        max_items=64,
    )
    api_token: Secret = secret(description="Intercom access token with Help Center read access")
    api_endpoint: str = setting(
        description="Regional Intercom API origin or trusted test origin",
        default="https://api.intercom.io",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles", "invalid user ID")


class Scope(ConfigModel):
    workspace_id: str = setting(description="Workspace ID", pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    collection_id: int = setting(
        description="Numeric Help Center collection ID", minimum=1, maximum=2**63 - 1
    )
