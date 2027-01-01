"""Credentials and scope for Google Calendar."""

from .._google import GoogleSettings
from ..config import ORIGIN, ConfigError, ConfigModel, setting
from ..gmail.config import _TEAM_EMAIL, address


class Settings(GoogleSettings):
    api_endpoint: str = setting(
        description="Trusted Google Calendar API origin without the version path",
        default="https://www.googleapis.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    calendar_id: str | None = setting(
        default=None,
        description="Stable calendar ID, not the primary alias",
        pattern=r"^[a-zA-Z0-9._+'#-]+@[a-zA-Z0-9.-]+$",
    )
    group: str | None = setting(
        default=None, description="Opt-in Workspace group email", pattern=_TEAM_EMAIL
    )
    admin: str | None = setting(
        default=None, description="Directory reader for the group", pattern=_TEAM_EMAIL
    )
    since_days: int | None = setting(
        default=None, minimum=1, maximum=365, description="Days back for team events (default 90)"
    )

    def __post_init__(self):
        if self.group is not None:
            if self.calendar_id or not address(self.group) or not address(self.admin):
                raise ConfigError("scope", "set group and admin instead of calendar_id")
            return
        if not self.calendar_id or self.admin is not None or self.since_days is not None:
            raise ConfigError("scope", "set calendar_id alone or group and admin")
        if self.calendar_id != self.calendar_id.strip():
            raise ConfigError("scope.calendar_id", "unexpected whitespace")
