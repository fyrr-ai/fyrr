"""Explicit fields in one Airtable table or discovery across a base."""

import re

from .._profiles import Token, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

TABLE_ID = re.compile(r"tbl[a-zA-Z0-9]{14}")
FIELD_ID = re.compile(r"fld[a-zA-Z0-9]{14}")


class Settings(ConfigModel):
    profiles: list[Token] = profiles()
    token: Secret = secret(description="Airtable personal access token with data.records:read")
    api_endpoint: str = setting(
        description="Airtable API origin or trusted proxy",
        default="https://api.airtable.com",
        pattern=ORIGIN,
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
    table_id: str | None = setting(description="Airtable table ID starting with tbl", default=None)
    fields: tuple[Field, ...] | None = setting(
        description="Fields in display order, starting with the title",
        min_items=1,
        max_items=64,
        default=None,
    )
    tables: tuple[str, ...] | None = setting(
        description="Table IDs or * for all tables (requires schema.bases:read)",
        min_items=1,
        default=None,
    )
    exclude: tuple[str, ...] | None = setting(description="Table IDs to omit", default=None)
    exclude_fields: tuple[str, ...] | None = setting(description="Field IDs to omit", default=None)

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["table_id", "fields"]}, {"required": ["tables"]}],
            "dependentRequired": {
                "table_id": ["fields"],
                "fields": ["table_id"],
                "exclude": ["tables"],
                "exclude_fields": ["tables"],
            },
        }

    def __post_init__(self):
        if not re.fullmatch(r"app[a-zA-Z0-9]{14}", self.base_id):
            raise ConfigError("scope.base_id", "expected a base ID")
        if self.tables is not None:
            if self.table_id is not None or self.fields is not None:
                raise ConfigError("scope.tables", "cannot combine with table_id or fields")
            for name, ids, pattern in (
                ("tables", self.tables, TABLE_ID),
                ("exclude", self.exclude, TABLE_ID),
                ("exclude_fields", self.exclude_fields, FIELD_ID),
            ):
                if ids is None or (name == "tables" and ids == ("*",)):
                    continue
                if len(set(ids)) != len(ids) or any(not pattern.fullmatch(i) for i in ids):
                    raise ConfigError(f"scope.{name}", "expected unique Airtable IDs")
            return
        if self.exclude is not None or self.exclude_fields is not None:
            raise ConfigError("scope", "exclude and exclude_fields require tables")
        if self.table_id is None or not TABLE_ID.fullmatch(self.table_id):
            raise ConfigError("scope.table_id", "expected a table ID")
        if (
            not self.fields
            or len({f.id for f in self.fields}) != len(self.fields)
            or any(not FIELD_ID.fullmatch(f.id) or not f.label.strip() for f in self.fields)
        ):
            raise ConfigError("scope.fields", "expected unique field IDs with nonblank labels")
