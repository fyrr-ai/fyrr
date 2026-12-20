"""One Airtable table with an explicit field allowlist."""

import re

from .._profiles import Token, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    token: Secret = secret(description="Airtable personal access token with data.records:read")
    api_endpoint: str = setting(
        description="Airtable API origin or trusted proxy",
        default="https://api.airtable.com",
        pattern="^https?://[^/?#@]+$",
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Field(ConfigModel):
    id: str = setting(description="Airtable field ID starting with fld")
    label: str = setting(description="Field label in the document")


class Scope(ConfigModel):
    base_id: str = setting(description="Airtable base ID starting with app")
    table_id: str = setting(description="Airtable table ID starting with tbl")
    fields: list[Field] = setting(
        description="Fields in display order, starting with the title", min_items=1, max_items=64
    )

    def __post_init__(self):
        if not re.fullmatch(r"app[a-zA-Z0-9]{14}", self.base_id):
            raise ConfigError("scope.base_id", "expected a base ID")
        if not re.fullmatch(r"tbl[a-zA-Z0-9]{14}", self.table_id):
            raise ConfigError("scope.table_id", "expected a table ID")
        if len({f.id for f in self.fields}) != len(self.fields) or any(
            not re.fullmatch(r"fld[a-zA-Z0-9]{14}", f.id) or not f.label.strip()
            for f in self.fields
        ):
            raise ConfigError("scope.fields", "expected unique field IDs with nonblank labels")
