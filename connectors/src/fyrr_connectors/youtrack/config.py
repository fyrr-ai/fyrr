"""One YouTrack project ID or a selection by short name."""

import re

from .._profiles import Token, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

DATABASE_ID = "^[0-9]{1,20}-[0-9]{1,20}$"


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    api_endpoint: str = setting(description="YouTrack origin without the /api path", pattern=ORIGIN)
    token: Secret = secret(description="YouTrack permanent token with Read Issue access")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


def short_name(key: str) -> bool:
    return bool(re.fullmatch(r"[\w.-]+", key)) and any(c.isalpha() for c in key)


class Scope(ConfigModel):
    project_id: str | None = setting(
        description="YouTrack project database ID, e.g. 0-7", pattern=DATABASE_ID, default=None
    )
    projects: tuple[str, ...] | None = setting(
        description="Project short names or * for all active projects", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Project short names to omit", min_items=1, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["project_id"]}, {"required": ["projects"]}],
            "dependentRequired": {"exclude": ["projects"]},
        }

    def __post_init__(self):
        if (self.project_id is None) == (self.projects is None):
            raise ConfigError("scope", "set exactly one of project_id or projects")
        if self.project_id is not None:
            if self.project_id != self.project_id.strip():
                raise ConfigError("scope.project_id", "unexpected whitespace")
            if self.exclude is not None:
                raise ConfigError("scope.exclude", "requires projects")
        for field, keys in (("projects", self.projects), ("exclude", self.exclude)):
            if keys is None or (field == "projects" and keys == ("*",)):
                continue
            if len(keys) != len(set(keys)) or not all(map(short_name, keys)):
                raise ConfigError(f"scope.{field}", "expected unique YouTrack project short names")
