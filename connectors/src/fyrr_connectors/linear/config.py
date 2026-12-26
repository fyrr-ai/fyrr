"""Linear personal API key and explicit team scope."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

UUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")
KEY = re.compile(r"[A-Z][A-Z0-9]{0,31}")


class Profile(Principal):
    linear_user_id: str | None = setting(
        description="Linear user UUID for author and assignee searches",
        pattern=f"^{UUID.pattern}$",
        default=None,
    )
    api_key: Secret = secret(description="Personal Linear API key environment reference")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_key: Secret = secret(description="Personal Linear API key environment reference")
    api_endpoint: str = setting(
        description="Linear API origin, or a trusted proxy or test server",
        default="https://api.linear.app",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        mapped = [p.linear_user_id or p.user_id for p in self.profiles]
        if len(set(mapped)) != len(mapped):
            raise ConfigError("settings.profiles", "duplicate Linear user ID")
        if len({self.api_key, *(p.api_key for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    team_ids: list[str] = setting(
        description="Unique Linear team UUIDs or keys", min_items=1, max_items=64
    )

    def __post_init__(self):
        if len(set(self.team_ids)) != len(self.team_ids) or not all(
            UUID.fullmatch(team) or KEY.fullmatch(team) for team in self.team_ids
        ):
            raise ConfigError(
                "scope.team_ids", "must be unique lowercase dashed UUIDs or uppercase team keys"
            )
