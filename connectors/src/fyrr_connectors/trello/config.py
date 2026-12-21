"""Credentials and scope for Trello."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    api_key: Secret = secret(description="Trello Power-Up API key")
    token: Secret = secret(description="Trello read-only token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_key: Secret = secret(description="Trello Power-Up API key")
    token: Secret = secret(description="Trello read-only token")
    api_endpoint: str = setting(
        description="Trusted Trello API origin without the version path",
        default="https://api.trello.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        parts = [self.api_key, self.token]
        for profile in self.profiles:
            parts.extend((profile.api_key, profile.token))
        if len(set(parts)) != len(parts):
            raise ConfigError("settings", "use separate keys and tokens for each account")


class Scope(ConfigModel):
    board_id: str = setting(description="Full board ID", pattern=r"^[a-f0-9]{24}$")

    def __post_init__(self):
        if self.board_id != self.board_id.strip():
            raise ConfigError("scope.board_id", "unexpected whitespace")
