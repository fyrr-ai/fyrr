"""One trusted PostgreSQL server and an explicit projection of one relation."""

import re
from ipaddress import IPv6Address

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Login(Principal):
    username: str = setting(description="Reader's PostgreSQL login role")
    password: Secret = secret(description="Reader's PostgreSQL password")


class Settings(ConfigModel):
    profiles: list[Login] = profiles()
    host: str = setting(description="Database DNS name or IP address")
    port: int = setting(description="PostgreSQL TCP port", default=5432, minimum=1, maximum=65535)
    database: str = setting(description="Database name")
    username: str = setting(description="Read-only login role")
    password: Secret = secret(description="Password for the login role")

    def __post_init__(self):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}", self.host):
            try:
                if IPv6Address(self.host).scope_id is not None:
                    raise ValueError
            except ValueError:
                raise ConfigError("settings.host", "expected a single server name or IP") from None
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        roles = [self.username, *(p.username for p in self.profiles)]
        passwords = [self.password, *(p.password for p in self.profiles)]
        if len(set(roles)) != len(roles) or len(set(passwords)) != len(passwords):
            raise ConfigError("settings.profiles", "use separate roles and passwords")
        for name in (self.database, *roles):
            if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.@-]{0,62}", name):
                raise ConfigError("settings", "expected simple database and login names")


class Scope(ConfigModel):
    schema: str = setting(description="Schema containing the table or view")
    table: str = setting(description="Table or view name")
    key: str = setting(description="Unique, stable, non-null row identifier column")
    columns: list[str] = setting(
        description="Columns to index in display order, starting with the title",
        min_items=1,
        max_items=64,
    )

    def __post_init__(self):
        # PostgreSQL silently truncates long identifiers. Never read a different column.
        for name in (self.schema, self.table, self.key, *self.columns):
            if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]{0,62}", name):
                raise ConfigError("scope", "expected simple identifiers of up to 63 bytes")
        if self.key in self.columns or len(set(self.columns)) != len(self.columns):
            raise ConfigError("scope.columns", "expected distinct columns excluding the key")
