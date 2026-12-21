"""Credentials and scope for Miro."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Personal Miro OAuth token with boards:read")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Miro OAuth token with boards:read")
    api_endpoint: str = setting(
        description="Trusted Miro API origin without the version path",
        default="https://api.miro.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [self.access_token, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    board_id: str = setting(
        description="Board ID from its URL", pattern=r"^[a-zA-Z0-9_-]{1,128}={0,2}$"
    )

    def __post_init__(self):
        if self.board_id != self.board_id.strip():
            raise ConfigError("scope.board_id", "unexpected whitespace")
