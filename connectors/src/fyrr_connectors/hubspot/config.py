"""HubSpot CRM object lists or one explicit batch of records."""

import re
from typing import Literal

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

_PROPERTIES = "Internal property names in display order, title first"
POSITIVE_ID = re.compile(r"[1-9][0-9]{0,19}")


class Profile(Principal):
    access_token: Secret = secret(description="User-level OAuth token for this HubSpot user")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="HubSpot access token with CRM object read access")
    api_endpoint: str = setting(
        description="HubSpot API origin or trusted proxy",
        default="https://api.hubapi.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if any(not POSITIVE_ID.fullmatch(p.user_id) for p in self.profiles):
            raise ConfigError("settings.profiles", "expected a numeric HubSpot user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        references = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(references) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


def _check_properties(names: list[str], path: str) -> None:
    if len(set(names)) != len(names) or any(not re.fullmatch(r"[a-zA-Z0-9_]+", n) for n in names):
        raise ConfigError(path, "expected unique internal property names")


class Object(ConfigModel):
    object_type: Literal["deals", "companies", "tickets", "contacts"] = setting(
        description="HubSpot CRM object type"
    )
    properties: list[str] = setting(description=_PROPERTIES, min_items=1, max_items=64)

    def __post_init__(self):
        _check_properties(self.properties, "scope.objects.properties")


class Scope(ConfigModel):
    objects: list[Object] | None = setting(
        description="Read all records of each selected type", default=None, min_items=1, max_items=4
    )
    object_type: Literal["deals", "companies"] | None = setting(
        description="HubSpot CRM object type for record_ids", default=None
    )
    record_ids: list[str] | None = setting(
        description="Record IDs", default=None, min_items=1, max_items=100
    )
    properties: list[str] | None = setting(
        description=_PROPERTIES, default=None, min_items=1, max_items=64
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [
                {"required": ["objects"]},
                {"required": ["record_ids"]},
            ],
            "dependentRequired": {
                "object_type": ["record_ids"],
                "properties": ["record_ids"],
                "record_ids": ["object_type", "properties"],
            },
        }

    def __post_init__(self):
        if self.objects:
            if self.object_type or self.record_ids or self.properties:
                raise ConfigError("scope", "set objects alone")
            if len({obj.object_type for obj in self.objects}) != len(self.objects):
                raise ConfigError("scope.objects", "duplicate object type")
            return
        if not self.object_type or not self.record_ids or not self.properties:
            raise ConfigError("scope", "set objects or object_type, record_ids and properties")
        if len(set(self.record_ids)) != len(self.record_ids) or any(
            not POSITIVE_ID.fullmatch(key) for key in self.record_ids
        ):
            raise ConfigError("scope.record_ids", "expected unique positive decimal record IDs")
        _check_properties(self.properties, "scope.properties")
