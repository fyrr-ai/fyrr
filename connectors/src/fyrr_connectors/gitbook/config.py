"""Credentials and one explicit GitBook space."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

ENTITY_ID = "^[a-zA-Z0-9_-]+$"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's GitBook personal access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="GitBook personal access token")
    api_endpoint: str = setting(
        description="GitBook API origin without the /v1 path",
        default="https://api.gitbook.com",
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
    space_id: str = setting(description="GitBook space ID", pattern=ENTITY_ID)

    def __post_init__(self):
        if self.space_id != self.space_id.strip():
            raise ConfigError("scope.space_id", "unexpected whitespace")
