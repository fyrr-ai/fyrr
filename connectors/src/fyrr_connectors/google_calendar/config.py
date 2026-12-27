"""Credentials and scope for Google Calendar."""

from .._google import GoogleSettings
from ..config import ORIGIN, ConfigError, ConfigModel, setting


class Settings(GoogleSettings):
    api_endpoint: str = setting(
        description="Trusted Google Calendar API origin without the version path",
        default="https://www.googleapis.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    calendar_id: str = setting(
        description="Stable calendar ID, not the primary alias",
        pattern=r"^[a-zA-Z0-9._+'#-]+@[a-zA-Z0-9.-]+$",
    )

    def __post_init__(self):
        if self.calendar_id != self.calendar_id.strip():
            raise ConfigError("scope.calendar_id", "unexpected whitespace")
