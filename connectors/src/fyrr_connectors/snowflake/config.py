"""One Snowflake account, read-only role and named view projection."""

import re

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

_NAME = r"^[A-Z_][A-Z0-9_]{0,62}$"


class Profile(Principal):
    access_token: Secret = secret(description="Snowflake OAuth access token")
    role: str = setting(description="Dedicated read-only role", pattern=_NAME)


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="Trusted Snowflake account HTTPS origin",
        pattern=r"^https?://[^/?#@\s]+$",
    )
    access_token: Secret = secret(description="Snowflake OAuth access token")
    warehouse: str = setting(description="Compute warehouse", pattern=_NAME)
    role: str = setting(description="Dedicated read-only role", pattern=_NAME)

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        for value in (self.warehouse, self.role, *(p.role for p in self.profiles)):
            if not re.fullmatch(_NAME, value):
                raise ConfigError("settings", "expected uppercase identifiers")
        ids = {p.user_id for p in self.profiles}
        if len(ids) != len(self.profiles) or any(user != user.strip() for user in ids):
            raise ConfigError("settings.profiles", "expected distinct user names")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    database: str = setting(description="View database", pattern=_NAME)
    schema: str = setting(description="View schema", pattern=_NAME)
    view: str = setting(description="View name", pattern=_NAME)
    key: str = setting(description="Stable, unique non-null key column", pattern=_NAME)
    columns: list[str] = setting(
        description="Columns to index in display order, starting with the title",
        min_items=1,
        max_items=64,
    )

    def __post_init__(self):
        for value in (self.database, self.schema, self.view, self.key):
            if not re.fullmatch(_NAME, value):
                raise ConfigError("scope", "expected uppercase identifiers")
        if (
            self.key in self.columns
            or len(set(self.columns)) != len(self.columns)
            or not all(re.fullmatch(_NAME, column) for column in self.columns)
        ):
            raise ConfigError(
                "scope.columns", "use distinct uppercase identifiers excluding the key"
            )
