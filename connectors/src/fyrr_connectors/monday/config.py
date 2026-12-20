"""One monday.com board with explicit text columns."""

import re

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    api_token: Secret = secret(description="Personal monday.com API token environment reference")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_token: Secret = secret(description="monday.com API v2 token with board read access")
    api_endpoint: str = setting(
        description="monday.com API origin or trusted test origin",
        default="https://api.monday.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.api_token, *(p.api_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    board_id: int = setting(description="Numeric board ID", minimum=1, maximum=2**63 - 1)
    column_ids: list[str] = setting(
        description="Text or long text column IDs", min_items=1, max_items=32
    )

    def __post_init__(self):
        if len(set(self.column_ids)) != len(self.column_ids) or not all(
            re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", value) for value in self.column_ids
        ):
            raise ConfigError("scope.column_ids", "must be unique column IDs")
