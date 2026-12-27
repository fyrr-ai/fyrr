"""Explicit record and field selections for one Salesforce object."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

API_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]*")


class Profile(Principal):
    access_token: Secret = secret(description="Personal Salesforce OAuth token for this user")


class App(ConfigModel):
    client_id: str = setting(description="Salesforce consumer key", pattern="^[!-~]+$")
    client_secret: Secret = secret(description="Salesforce consumer secret")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret | None = secret(
        description="Salesforce OAuth access token", required=False
    )
    app: App | None = setting(description="Salesforce OAuth client credentials", default=None)
    api_endpoint: str = setting(
        description="Salesforce My Domain or instance origin",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and not re.fullmatch(
            r"https://[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[a-z]{1,63})?\.my\.salesforce\.com",
            self.api_endpoint,
        ):
            raise ConfigError(
                "settings.api_endpoint", "use a Salesforce My Domain endpoint with app"
            )
        if any(not re.fullmatch(r"005[A-Za-z0-9]{15}", p.user_id) for p in self.profiles):
            raise ConfigError("settings.profiles", "expected an 18-character Salesforce user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        content = self.app.client_secret if self.app else self.access_token
        tokens = {content, *(p.access_token for p in self.profiles)}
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
