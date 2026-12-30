"""Outline API key and collection selection."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

UUID = r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


class Settings(ConfigModel):
    api_endpoint: str = setting(description="Outline origin without /api", pattern=ORIGIN)
    api_key: Secret = secret(
        description="documents.list, collections.list for multiple collections, documents.users "
        "for sync"
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")


class Scope(ConfigModel):
    collection_id: str | None = setting(
        description="One Outline collection UUID", pattern=UUID, default=None
    )
    collections: tuple[str, ...] | None = setting(
        description="Collection UUIDs or * for all eligible collections", default=None, min_items=1
    )
    exclude: tuple[str, ...] | None = setting(description="Collection UUIDs to omit", default=None)

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["collection_id"]}, {"required": ["collections"]}],
            "dependentRequired": {"exclude": ["collections"]},
        }

    def __post_init__(self):
        if (self.collection_id is None) == (self.collections is None):
            raise ConfigError("scope", "set exactly one of collection_id and collections")
        if self.collection_id is not None:
            if self.exclude is not None:
                raise ConfigError("scope.exclude", "requires collections")
            if not re.fullmatch(UUID, self.collection_id):
                raise ConfigError("scope.collection_id", "expected a lowercase collection UUID")
        elif self.collections != ("*",) and any(
            not re.fullmatch(UUID, c) for c in self.collections or ()
        ):
            raise ConfigError("scope.collections", "expected collection UUIDs or * alone")
        if any(not re.fullmatch(UUID, c) for c in self.exclude or ()):
            raise ConfigError("scope.exclude", "expected collection UUIDs")
