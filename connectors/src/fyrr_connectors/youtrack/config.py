"""One YouTrack project ID or a selection by short name."""

import re

from .._profiles import ProfiledSettings, Token, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

DATABASE_ID = "^[0-9]{1,20}-[0-9]{1,20}$"


class Settings(ProfiledSettings):
    profiles: list[Token] = profiles()
    api_endpoint: str = setting(description="YouTrack origin without the /api path", pattern=ORIGIN)
    token: Secret = secret(description="YouTrack permanent token with Read Issue access")


def short_name(key: str) -> bool:
    return bool(re.fullmatch(r"[\w.-]+", key)) and any(c.isalpha() for c in key)


class Scope(
    ConfigModel,
    schema={
        "oneOf": [{"required": ["project_id"]}, {"required": ["projects"]}],
        "dependentRequired": {"exclude": ["projects"]},
    },
):
    project_id: str | None = setting(
        description="YouTrack project database ID, e.g. 0-7", pattern=DATABASE_ID, default=None
    )
    projects: tuple[str, ...] | None = setting(
        description="Project short names or * for all active projects", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Project short names to omit", min_items=1, default=None
    )

    def __post_init__(self):
        if (self.project_id is None) == (self.projects is None):
            raise ConfigError("scope", "set exactly one of project_id or projects")
        if self.project_id is not None and self.exclude is not None:
            raise ConfigError("scope.exclude", "requires projects")
        for field, keys in (("projects", self.projects), ("exclude", self.exclude)):
            if keys is None or (field == "projects" and keys == ("*",)):
                continue
            if len(keys) != len(set(keys)) or not all(map(short_name, keys)):
                raise ConfigError(f"scope.{field}", "expected unique YouTrack project short names")
