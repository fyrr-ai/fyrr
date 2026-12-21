"""Credentials and scope for Google Calendar."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class AccessToken(Principal):
    access_token: Secret = secret(description="Reader's Google Calendar OAuth access token")


class Settings(ConfigModel):
    profiles: list[AccessToken] = profiles()
    access_token: Secret = secret(
        description="Google Calendar OAuth token with calendar.events.readonly"
    )
    api_endpoint: str = setting(
        description="Trusted Google Calendar API origin without the version path",
        default="https://www.googleapis.com",
        pattern=r"^https?://[^/?#@\\\s]+$",
    )

    def __post_init__(self):
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected an API origin")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [self.access_token, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    calendar_id: str = setting(
        description="Stable calendar ID, not the primary alias",
        pattern=r"^[a-zA-Z0-9._+'#-]+@[a-zA-Z0-9.-]+$",
    )

    def __post_init__(self):
        if self.calendar_id != self.calendar_id.strip():
            raise ConfigError("scope.calendar_id", "unexpected whitespace")
