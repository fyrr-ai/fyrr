"""Credentials and one explicit Coda document."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class ApiToken(Principal):
    api_token: Secret = secret(description="Principal's Coda API token")


class Settings(ConfigModel):
    profiles: list[ApiToken] = profiles()
    api_token: Secret = secret(description="Coda API token")
    api_endpoint: str = setting(
        description="Coda API origin without the /apis/v1 path",
        default="https://coda.io",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.api_token, *(p.api_token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    doc_id: str = setting(description="Coda document ID", pattern="^[a-zA-Z0-9_-]+$")

    def __post_init__(self):
        if self.doc_id != self.doc_id.strip():
            raise ConfigError("scope.doc_id", "unexpected whitespace")
