"""One explicit batch of HubSpot deals or companies."""

import re
from typing import Literal

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="User-level OAuth token for this HubSpot user")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="HubSpot access token with CRM object read access")
    api_endpoint: str = setting(
        description="HubSpot API origin or trusted proxy",
        default="https://api.hubapi.com",
        pattern="^https?://[^/?#@]+$",
    )

    def __post_init__(self):
        if any(not re.fullmatch(r"[1-9][0-9]{0,19}", p.user_id) for p in self.profiles):
            raise ConfigError("settings.profiles", "expected a numeric HubSpot user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        references = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(references) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    object_type: Literal["deals", "companies"] = setting(description="HubSpot CRM object type")
    record_ids: list[str] = setting(description="Record IDs", min_items=1, max_items=100)
    properties: list[str] = setting(
        description="Internal property names in display order, title first",
        min_items=1,
        max_items=64,
    )

    def __post_init__(self):
        if len(set(self.record_ids)) != len(self.record_ids) or any(
            not re.fullmatch(r"[1-9][0-9]{0,19}", key) for key in self.record_ids
        ):
            raise ConfigError("scope.record_ids", "expected unique positive decimal record IDs")
        if len(set(self.properties)) != len(self.properties) or any(
            not re.fullmatch(r"[a-zA-Z0-9_]+", name) for name in self.properties
        ):
            raise ConfigError("scope.properties", "expected unique internal property names")
