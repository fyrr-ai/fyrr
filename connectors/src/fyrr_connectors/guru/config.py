"""Guru collection and user credentials."""

import re

from .._profiles import Principal, check_profiles, profiles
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
        if len({p.username.casefold() for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate Guru login")
        check_profiles(self)


class Scope(
    ConfigModel,
    schema={
        "oneOf": [{"required": ["collection_id"]}, {"required": ["collections"]}],
        "dependentRequired": {"exclude": ["collections"]},
    },
):
    collection_id: str | None = setting(
        description="Guru collection UUID", pattern=GURU_ID, default=None
    )
    collections: tuple[str, ...] | None = setting(
        description="Collection IDs or * for all collections", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Collection IDs to omit", min_items=1, default=None
    )

    def __post_init__(self):
        if (self.collection_id is None) == (self.collections is None):
            raise ConfigError("scope", "set exactly one of collection_id and collections")
        if self.collection_id is not None and self.exclude is not None:
            raise ConfigError("scope.exclude", "requires collections")
        for name, ids in (("collections", self.collections), ("exclude", self.exclude)):
            if ids is None or (name == "collections" and ids == ("*",)):
                continue
            if len(ids) != len(set(ids)) or any(not COLLECTION_ID.fullmatch(i) for i in ids):
                raise ConfigError(f"scope.{name}", "expected unique Guru collection IDs")
