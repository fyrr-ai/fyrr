"""Credentials and scope for Google Chat."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Google Chat user OAuth token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(
        description="Google Chat OAuth token with chat.spaces.readonly and chat.messages.readonly"
    )
    api_endpoint: str = setting(
        description="Trusted Google Chat API origin without the version path",
        default="https://chat.googleapis.com",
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
    space_id: str = setting(
        description="ID of a named space with history enabled", pattern=r"^[a-zA-Z0-9_-]{1,128}$"
    )

    def __post_init__(self):
        if self.space_id != self.space_id.strip():
            raise ConfigError("scope.space_id", "unexpected whitespace")
