"""One Asana project per source."""

from .._profiles import Token, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    token: Secret = secret(description="Asana personal access token environment reference")
    api_endpoint: str = setting(
        description="Asana API origin, or a trusted proxy or test server",
        default="https://app.asana.com",
        pattern="^https?://[^/?#@]+$",
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    project_gid: str = setting(description="Asana project GID", pattern="^[1-9][0-9]*$")
