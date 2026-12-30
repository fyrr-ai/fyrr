"""One numeric Jira Data Center project or a selection by project key."""

import re

from .._atlassian_dc import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

PROJECT_KEY = re.compile(r"[A-Z][A-Z0-9_]*")


class Scope(ConfigModel):
    project_id: int | None = setting(
        description="Numeric Jira project ID", minimum=1, maximum=2**63 - 1, default=None
    )
    project_keys: tuple[str, ...] | None = setting(
        description="Project keys or * for all eligible projects", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Project keys to omit from project_keys", min_items=1, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["project_id"]}, {"required": ["project_keys"]}],
            "dependentRequired": {"exclude": ["project_keys"]},
        }

    def __post_init__(self):
        if (self.project_id is None) == (self.project_keys is None):
            raise ConfigError("scope", "set exactly one of project_id or project_keys")
        if self.project_id is not None and self.exclude is not None:
            raise ConfigError("scope.exclude", "requires project_keys")
        for name, keys in (("project_keys", self.project_keys), ("exclude", self.exclude)):
            if keys is None or (name == "project_keys" and keys == ("*",)):
                continue
            if len(keys) != len(set(keys)) or any(not PROJECT_KEY.fullmatch(k) for k in keys):
                raise ConfigError(f"scope.{name}", "expected unique Jira project keys")
