"""Linear personal API key and explicit team scope."""

import re

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

UUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")


class Profile(Principal):
    api_key: Secret = secret(description="Personal Linear API key environment reference")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_key: Secret = secret(description="Personal Linear API key environment reference")
    api_endpoint: str = setting(
        description="Linear API origin, or a trusted proxy or test server",
        default="https://api.linear.app",
        pattern="^https?://[^/?#@]+$",
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.api_key, *(p.api_key for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    team_ids: list[str] = setting(description="Unique Linear team UUIDs", min_items=1, max_items=64)

    def __post_init__(self):
        if len(set(self.team_ids)) != len(self.team_ids) or not all(
            UUID.fullmatch(team) for team in self.team_ids
        ):
            raise ConfigError("scope.team_ids", "must be unique lowercase dashed UUIDs")
