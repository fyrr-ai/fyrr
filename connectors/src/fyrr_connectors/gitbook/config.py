"""Credentials and GitBook space selection."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

ENTITY_ID = "^[a-zA-Z0-9_-]+$"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's GitBook personal access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="GitBook personal access token")
    api_endpoint: str = setting(
        description="GitBook API origin without the /v1 path",
        default="https://api.gitbook.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [self.access_token, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    space_id: str | None = setting(
        description="One GitBook space ID", pattern=ENTITY_ID, default=None
    )
    organization_id: str | None = setting(
        description="GitBook organization ID", pattern=ENTITY_ID, default=None
    )
    spaces: tuple[str, ...] | None = setting(
        description="Space IDs or * for all documentation spaces", default=None, min_items=1
    )
    exclude: tuple[str, ...] | None = setting(description="Space IDs to omit", default=None)

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [{"required": ["space_id"]}, {"required": ["organization_id", "spaces"]}]
        schema["dependentRequired"] = {
            "organization_id": ["spaces"],
            "spaces": ["organization_id"],
            "exclude": ["spaces"],
        }
        item = {"type": "string", "pattern": ENTITY_ID}
        schema["properties"]["exclude"].update(uniqueItems=True, items=item)
        schema["properties"]["spaces"].update(
            uniqueItems=True, oneOf=[{"items": item}, {"const": ["*"]}]
        )
        return schema

    def __post_init__(self):
        if self.space_id is not None:
            if (
                self.organization_id is not None
                or self.spaces is not None
                or self.exclude is not None
            ):
                raise ConfigError(
                    "scope.space_id", "cannot combine with organization_id, spaces or exclude"
                )
            if not re.fullmatch(ENTITY_ID, self.space_id):
                raise ConfigError("scope.space_id", "invalid space ID")
            return
        if not self.organization_id or not self.spaces:
            raise ConfigError("scope", "set space_id or both organization_id and spaces")
        if not re.fullmatch(ENTITY_ID, self.organization_id):
            raise ConfigError("scope.organization_id", "invalid organization ID")
        for key, ids in (("spaces", self.spaces), ("exclude", self.exclude or ())):
            if key == "spaces" and ids == ("*",):
                continue
            if len(set(ids)) != len(ids) or any(not re.fullmatch(ENTITY_ID, i) for i in ids):
                raise ConfigError(f"scope.{key}", "expected distinct space IDs")
