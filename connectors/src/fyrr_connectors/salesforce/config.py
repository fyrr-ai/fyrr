"""Salesforce object queries or a collection of records selected by ID."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

API_NAME = r"^[A-Za-z][A-Za-z0-9_]*$"
RECORD_ID = r"^[A-Za-z0-9]{18}$"
FIELDS = "Field API names in display order, starting with the title"


def _words(words: str) -> str:
    # JSON Schema patterns have no case-insensitive flag.
    return "|".join("".join(f"[{c}{c.lower()}]" for c in word) for word in words.split())


# A filter cannot add a subquery, truncate a walk or lock records. Ignore
# keywords inside string literals such as Status = 'Waiting for customer'.
CLAUSES = _words("SELECT FROM WHERE WITH GROUP HAVING ORDER LIMIT OFFSET FOR UPDATE USING ALL")
UNSAFE = (
    r"[;\\/\x00-\x1f\x7f-\x9f\u2028\u2029]|--"
    rf"|^(?:[^']*'[^']*')*[^']*\b(?:{CLAUSES})\b"
    r"|^(?:[^']*'[^']*')*[^']*'[^']*$"
)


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


def _fields_schema(schema: dict) -> dict:
    fields = schema["properties"]["fields"]
    fields["uniqueItems"] = True
    fields["items"]["pattern"] = API_NAME
    fields["items"]["not"] = {"pattern": rf"^(?:{_words('ID ATTRIBUTES')})$|\n"}
    schema["properties"]["object_name"]["not"] = {"pattern": r"\n"}
    return schema


def _check_fields(name: str, fields: list[str]) -> None:
    if not re.fullmatch(API_NAME, name):
        raise ConfigError("scope.object_name", "expected an object API name")
    names = {field.lower() for field in fields}
    if (
        len(names) != len(fields)
        or names & {"id", "attributes"}
        or not all(re.fullmatch(API_NAME, field) for field in fields)
    ):
        raise ConfigError(
            "scope.fields", "expected unique field API names except Id and attributes"
        )


class Object(ConfigModel):
    object_name: str = setting(description="Salesforce object API name", pattern=API_NAME)
    fields: list[str] = setting(description=FIELDS, min_items=1, max_items=64)
    where: str | None = setting(
        description="SOQL filter without WHERE", pattern=r"\S", default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = _fields_schema(super().json_schema())
        schema["properties"]["where"]["not"] = {"pattern": UNSAFE}
        return schema

    def __post_init__(self):
        _check_fields(self.object_name, self.fields)
        if self.where is not None and re.search(UNSAFE, self.where):
            raise ConfigError("scope.objects.where", "expected a single SOQL filter")


class Scope(ConfigModel):
    objects: list[Object] | None = setting(
        description="Objects to query, each API name once", min_items=1, default=None
    )
    object_name: str | None = setting(
        description="Salesforce object API name", pattern=API_NAME, default=None
    )
    record_ids: list[str] | None = setting(
        description="18-character record IDs of this object",
        min_items=1,
        max_items=2000,
        default=None,
    )
    fields: list[str] | None = setting(description=FIELDS, min_items=1, max_items=64, default=None)

    @classmethod
    def json_schema(cls) -> dict:
        schema = _fields_schema(super().json_schema())
        schema["oneOf"] = [{"required": ["objects"]}, {"required": ["record_ids"]}]
        schema["dependentRequired"] = {
            "object_name": ["record_ids"],
            "fields": ["record_ids"],
            "record_ids": ["object_name", "fields"],
        }
        props = schema["properties"]
        props["objects"]["uniqueItems"] = props["record_ids"]["uniqueItems"] = True
        props["record_ids"]["items"].update({"pattern": RECORD_ID, "not": {"pattern": r"\n"}})
        return schema

    def __post_init__(self):
        if self.objects is not None:
            if any(v is not None for v in (self.object_name, self.fields, self.record_ids)):
                raise ConfigError("scope", "objects cannot be combined with a record selection")
            if len({obj.object_name.lower() for obj in self.objects}) != len(self.objects):
                raise ConfigError("scope.objects", "duplicate object name")
            return
        if self.object_name is None or self.fields is None or self.record_ids is None:
            raise ConfigError("scope", "set objects or object_name, record_ids and fields")
        _check_fields(self.object_name, self.fields)
        if len(set(self.record_ids)) != len(self.record_ids) or any(
            not re.fullmatch(RECORD_ID, key) for key in self.record_ids
        ):
            raise ConfigError("scope.record_ids", "expected unique 18-character record IDs")
