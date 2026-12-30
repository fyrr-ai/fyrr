"""Global Confluence Data Center spaces."""

import re

from .._atlassian_dc import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

SPACE_KEY = re.compile(r"^[a-zA-Z0-9_]{1,255}$")


class Scope(ConfigModel):
    space_key: str | None = setting(
        description="Global space key", pattern=SPACE_KEY.pattern, default=None
    )
    space_keys: tuple[str, ...] | None = setting(
        description="Space keys or * for all current global spaces", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Space keys to omit from space_keys", min_items=1, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["space_key"]}, {"required": ["space_keys"]}],
            "dependentRequired": {"exclude": ["space_keys"]},
        }

    def __post_init__(self):
        if (self.space_key is None) == (self.space_keys is None):
            raise ConfigError("scope", "set exactly one of space_key or space_keys")
        if self.space_key is not None:
            if self.space_key != self.space_key.strip():
                raise ConfigError("scope.space_key", "unexpected whitespace")
            if self.exclude is not None:
                raise ConfigError("scope.exclude", "requires space_keys")
            return
        for name, keys in (("space_keys", self.space_keys), ("exclude", self.exclude)):
            if keys is None or (name == "space_keys" and keys == ("*",)):
                continue
            if len(keys) != len(set(keys)) or any(not SPACE_KEY.fullmatch(k) for k in keys):
                raise ConfigError(f"scope.{name}", "expected unique global space keys")
        if not set(self.space_keys or ()) - set(self.exclude or ()):
            raise ConfigError("scope.exclude", "must leave at least one space")
