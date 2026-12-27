"""Credentials and scope for Google Chat."""

from .._google import GoogleSettings
from ..config import ORIGIN, ConfigError, ConfigModel, setting


class Settings(GoogleSettings):
    api_endpoint: str = setting(
        description="Trusted Google Chat API origin without the version path",
        default="https://chat.googleapis.com",
        pattern=ORIGIN,
    )

    subject: str | None = setting(
        description="Workspace user the service account acts as",
        default=None,
        pattern=r"^[A-Za-z0-9._+'-]+@[A-Za-z0-9.-]+$",
    )

    def __post_init__(self):
        super().__post_init__()
        if self.service_account and (not self.subject or self.subject != self.subject.strip()):
            raise ConfigError("settings.subject", "service_account needs a Workspace user address")


class Scope(ConfigModel):
    space_id: str = setting(
        description="ID of a named space with history enabled", pattern=r"^[a-zA-Z0-9_-]{1,128}$"
    )

    def __post_init__(self):
        if self.space_id != self.space_id.strip():
            raise ConfigError("scope.space_id", "unexpected whitespace")
