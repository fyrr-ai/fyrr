"""One Bitbucket Cloud repository per source."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's personal Bitbucket bearer token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(
        description="Bitbucket bearer token with pull request read access"
    )
    api_endpoint: str = setting(
        description="Bitbucket Cloud API origin, or a trusted test origin",
        default="https://api.bitbucket.org",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    workspace: str = setting(description="Workspace ID", pattern=r"^[a-z0-9_-][a-z0-9_-]{0,99}$")
    repository: str = setting(
        description="Repository slug", pattern=r"^[a-z0-9_-][a-z0-9_.-]{0,99}$"
    )

    def __post_init__(self):
        for key in ("workspace", "repository"):
            value = getattr(self, key)
            if value != value.strip():
                raise ConfigError(f"scope.{key}", "unexpected whitespace")
