"""Credentials and explicit Coda documents."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

DOC_ID = "^[a-zA-Z0-9_-]+$"


class ApiToken(Principal):
    api_token: Secret = secret(description="Principal's Coda API token")


class Settings(ConfigModel):
    profiles: list[ApiToken] = profiles()
    api_token: Secret = secret(description="Coda API token")
    api_endpoint: str = setting(
        description="Coda API origin without the /apis/v1 path",
        default="https://coda.io",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.api_token, *(p.api_token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    doc_id: str | None = setting(description="One Coda document ID", pattern=DOC_ID, default=None)
    doc_ids: tuple[str, ...] | None = setting(
        description="Explicit Coda document IDs", default=None, min_items=1, max_items=256
    )
    exclude: tuple[str, ...] | None = setting(
        description="Document IDs to omit", default=None, min_items=1, max_items=256
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [{"required": ["doc_id"]}, {"required": ["doc_ids"]}]
        schema["dependentRequired"] = {"exclude": ["doc_ids"]}
        fields = schema["properties"]
        fields["doc_id"]["not"] = {"pattern": "\n"}
        item = {"type": "string", "pattern": DOC_ID, "not": {"pattern": "\n"}}
        for field in ("doc_ids", "exclude"):
            fields[field].update(uniqueItems=True, items=item)
        return schema

    def __post_init__(self):
        if (self.doc_id is None) == (self.doc_ids is None):
            raise ConfigError("scope", "set exactly one of doc_id and doc_ids")
        if self.doc_id is not None:
            if self.exclude is not None:
                raise ConfigError("scope.exclude", "requires doc_ids")
            if not re.fullmatch(DOC_ID, self.doc_id):
                raise ConfigError("scope.doc_id", "invalid document ID")
            return
        assert self.doc_ids
        for field, ids in (("doc_ids", self.doc_ids), ("exclude", self.exclude or ())):
            if "*" in ids:
                raise ConfigError(f"scope.{field}", "wildcards are not supported")
            if len(set(ids)) != len(ids) or any(not re.fullmatch(DOC_ID, doc) for doc in ids):
                raise ConfigError(f"scope.{field}", "expected distinct document IDs")
        if not set(self.exclude or ()) < set(self.doc_ids):
            raise ConfigError("scope.exclude", "must omit only named IDs and leave a document")
