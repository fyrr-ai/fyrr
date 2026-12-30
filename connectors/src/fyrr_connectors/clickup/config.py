"""A ClickUp List or a selection of Workspace Spaces."""

import re

from .._profiles import Token, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

ID = re.compile(r"^[1-9][0-9]*$")


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    token: Secret = secret(description="ClickUp personal API token environment reference")
    api_endpoint: str = setting(
        description="ClickUp API origin, or a trusted proxy or test server",
        default="https://api.clickup.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    list_id: int | None = setting(
        description="Numeric ClickUp home List ID", minimum=1, default=None
    )
    workspace_id: str | None = setting(
        description="ClickUp Workspace ID", pattern=ID.pattern, default=None
    )
    spaces: tuple[str, ...] | None = setting(
        description="Space IDs or * for all public, active Spaces", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(description="Space IDs to omit", default=None)

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        fields = schema["properties"]
        # A regex $ can also match before a final newline.
        numeric = {"type": "string", "pattern": ID.pattern, "not": {"pattern": "\n"}}
        fields["workspace_id"].update(numeric)
        ids = {"items": numeric, "uniqueItems": True}
        fields["exclude"].update(ids)
        fields["spaces"]["oneOf"] = [{"const": ["*"]}, ids]
        schema["oneOf"] = [
            {"required": ["list_id"], "maxProperties": 1},
            {"required": ["workspace_id", "spaces"], "not": {"required": ["list_id"]}},
        ]
        return schema

    def __post_init__(self):
        if self.list_id is not None:
            if self.workspace_id is not None or self.spaces is not None or self.exclude is not None:
                raise ConfigError("scope", "list_id must stand alone")
            return
        if not self.workspace_id or not ID.fullmatch(self.workspace_id) or not self.spaces:
            raise ConfigError("scope", "set list_id or both workspace_id and spaces")
        for field, values in (("spaces", self.spaces), ("exclude", self.exclude or ())):
            if field == "spaces" and values == ("*",):
                continue
            if len(set(values)) != len(values) or not all(ID.fullmatch(v) for v in values):
                raise ConfigError(f"scope.{field}", "expected unique numeric Space IDs")
        if set(self.spaces).intersection(self.exclude or ()):
            raise ConfigError("scope.exclude", "must not overlap explicit spaces")
