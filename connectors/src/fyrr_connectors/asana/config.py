"""One Asana project or a selection within a workspace."""

import re

from .._profiles import ProfiledSettings, Token, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ProfiledSettings):
    profiles: list[Token] = profiles()
    token: Secret = secret(description="Asana personal access token environment reference")
    api_endpoint: str = setting(
        description="Asana API origin, or a trusted proxy or test server",
        default="https://app.asana.com",
        pattern=ORIGIN,
    )


GID = r"^[1-9][0-9]*$"


class Scope(
    ConfigModel,
    schema={
        "oneOf": [{"required": ["project_gid"]}, {"required": ["workspace_gid", "projects"]}],
        "dependentRequired": {
            "exclude": ["projects"],
            "projects": ["workspace_gid"],
            "workspace_gid": ["projects"],
        },
    },
):
    project_gid: str | None = setting(description="Asana project GID", pattern=GID, default=None)
    workspace_gid: str | None = setting(
        description="Asana workspace GID", pattern=GID, default=None
    )
    projects: tuple[str, ...] | None = setting(
        description="Project GIDs or * for active workspace-wide projects",
        min_items=1,
        default=None,
    )
    exclude: tuple[str, ...] | None = setting(
        description="Project GIDs to omit", min_items=1, default=None
    )

    def __post_init__(self):
        if not re.fullmatch(GID, self.project_gid or self.workspace_gid or ""):
            raise ConfigError("scope", "expected an Asana project or workspace GID")
        if self.project_gid:
            if self.workspace_gid or self.projects or self.exclude:
                raise ConfigError("scope.project_gid", "cannot combine with workspace selection")
            return
        if not self.workspace_gid or not self.projects:
            raise ConfigError("scope", "set project_gid or both workspace_gid and projects")
        for name, ids in (("projects", self.projects), ("exclude", self.exclude)):
            if not ids or (name == "projects" and ids == ("*",)):
                continue
            if len(set(ids)) != len(ids) or any(not re.fullmatch(GID, gid) for gid in ids):
                raise ConfigError(f"scope.{name}", "expected unique Asana project GIDs")
