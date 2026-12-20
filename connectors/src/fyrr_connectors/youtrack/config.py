"""One YouTrack project per source."""

from .._profiles import Token, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

DATABASE_ID = "^[0-9]{1,20}-[0-9]{1,20}$"


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    api_endpoint: str = setting(
        description="YouTrack origin without the /api path", pattern=r"^https?://[^/?#@\s]+$"
    )
    token: Secret = secret(description="YouTrack permanent token with Read Issue access")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    project_id: str = setting(
        description="YouTrack project database ID, e.g. 0-7", pattern=DATABASE_ID
    )

    def __post_init__(self):
        if self.project_id != self.project_id.strip():
            raise ConfigError("scope.project_id", "unexpected whitespace")
