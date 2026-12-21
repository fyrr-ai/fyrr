"""Explicit record and field selections for one Salesforce object."""

import re

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

API_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]*")


class Profile(Principal):
    access_token: Secret = secret(description="Personal Salesforce OAuth token for this user")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Salesforce OAuth access token")
    api_endpoint: str = setting(
        description="Salesforce instance origin from the OAuth response",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if any(not re.fullmatch(r"005[A-Za-z0-9]{15}", p.user_id) for p in self.profiles):
            raise ConfigError("settings.profiles", "expected an 18-character Salesforce user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != len(self.profiles) + 1:
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    object_name: str = setting(description="Salesforce object API name")
    record_ids: list[str] = setting(
        description="18-character record IDs of this object", min_items=1, max_items=2000
    )
    fields: list[str] = setting(
        description="Field API names in display order, starting with the title",
        min_items=1,
        max_items=64,
    )

    def __post_init__(self):
        if not API_NAME.fullmatch(self.object_name):
            raise ConfigError("scope.object_name", "expected an object API name")
        if len(set(self.record_ids)) != len(self.record_ids) or any(
            not re.fullmatch(r"[a-zA-Z0-9]{18}", key) for key in self.record_ids
        ):
            raise ConfigError("scope.record_ids", "expected unique 18-character record IDs")
        names = {field.lower() for field in self.fields}
        if (
            len(names) != len(self.fields)
            or names & {"id", "attributes"}
            or not all(API_NAME.fullmatch(field) for field in self.fields)
        ):
            raise ConfigError(
                "scope.fields", "expected unique field API names except Id and attributes"
            )
