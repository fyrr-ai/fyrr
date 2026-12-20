"""Common settings for Atlassian Data Center deployments."""

from ._profiles import Principal, profiles
from .config import ConfigError, ConfigModel, Secret, secret, setting


class ApiToken(Principal):
    api_token: Secret = secret(description="Personal access token for this reader")


class Settings(ConfigModel):
    profiles: list[ApiToken] = profiles()
    api_endpoint: str = setting(
        description="Trusted HTTPS origin of the Data Center deployment",
        pattern=r"^https?://[^/?#@\s]+$",
    )
    api_token: Secret = secret(description="Personal access token for a read-only service account")
    context_path: str = setting(
        description="Application context path such as /jira, empty for root deployments",
        pattern=r"^(/[A-Za-z0-9_-]+)*$",
        default="",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if self.context_path != self.context_path.strip():
            raise ConfigError("settings.context_path", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.api_token, *(p.api_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")
