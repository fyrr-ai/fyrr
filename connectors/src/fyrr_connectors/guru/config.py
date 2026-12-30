"""Guru collection and user credentials."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

GURU_ID = "^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"
COLLECTION_ID = re.compile(rf"{GURU_ID}|col_[a-zA-Z0-9_-]{{1,60}}")
LOGIN = r"^[^:\s@]+@[^:\s@]+$"


class Profile(Principal):
    username: str = setting(description="Guru user login", pattern=LOGIN)
    user_token: Secret = secret(description="Personal Guru API token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    collection_token: Secret | None = secret(
        description="Guru read-only collection token", required=False
    )
    username: str | None = setting(
        description="Guru login for collections", pattern=LOGIN, default=None
    )
    user_token: Secret | None = secret(
        description="Guru user token for collections", required=False
    )
    api_endpoint: str = setting(
        description="Guru API origin without the /api/v1 path",
        default="https://api.getguru.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if (self.collection_token is None) == (self.user_token is None) or (
            (self.username is None) != (self.user_token is None)
        ):
            raise ConfigError("settings", "set collection_token or both username and user_token")
        if self.username and self.username != self.username.strip():
            raise ConfigError("settings.username", "unexpected whitespace")
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(
            p.user_id != p.user_id.strip() or p.username != p.username.strip()
            for p in self.profiles
        ):
            raise ConfigError("settings.profiles", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({p.username.casefold() for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate Guru login")
        tokens = {self.collection_token or self.user_token, *(p.user_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    collection_id: str | None = setting(
        description="Guru collection UUID", pattern=GURU_ID, default=None
    )
    collections: tuple[str, ...] | None = setting(
        description="Collection IDs or * for all collections", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Collection IDs to omit", min_items=1, default=None
    )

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
            if self.collection_id != self.collection_id.strip():
                raise ConfigError("scope.collection_id", "unexpected whitespace")
        for name, ids in (("collections", self.collections), ("exclude", self.exclude)):
            if ids is None or (name == "collections" and ids == ("*",)):
                continue
            if len(ids) != len(set(ids)) or any(not COLLECTION_ID.fullmatch(i) for i in ids):
                raise ConfigError(f"scope.{name}", "expected unique Guru collection IDs")
