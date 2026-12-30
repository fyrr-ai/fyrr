"""BookStack API credentials and book selection."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

# Match one path segment in both Python and the writer's JSON Schema engine.
SLUG = re.compile(r"^(?!\.{1,2}$)[^\s\x00-\x1f\x7f-\x9f\ufeff/\\*?#]+$")


class Profile(Principal):
    token_id: Secret = secret(description="BookStack API token ID")
    token_secret: Secret = secret(description="BookStack API token secret")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="BookStack origin without the /api path", pattern=ORIGIN
    )
    token_id: Secret = secret(description="BookStack API token ID")
    token_secret: Secret = secret(description="BookStack API token secret")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        parts = [self.token_id, self.token_secret]
        for profile in self.profiles:
            parts.extend((profile.token_id, profile.token_secret))
        if len(set(parts)) != len(parts):
            raise ConfigError("settings", "use separate token IDs and secrets for each account")


class Scope(ConfigModel):
    book_ids: list[int] | None = setting(
        description="Numeric BookStack book IDs", min_items=1, max_items=256, default=None
    )
    books: tuple[str, ...] | None = setting(
        description="Book slugs or * for all visible books", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Book slugs to omit", min_items=1, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        fields = schema["properties"]
        fields["book_ids"]["uniqueItems"] = True
        fields["book_ids"]["items"].update(minimum=1, maximum=2**63 - 1)
        slug = {"type": "string", "pattern": SLUG.pattern, "not": {"pattern": "\n"}}
        names = {"items": slug, "uniqueItems": True}
        fields["books"]["oneOf"] = [{"const": ["*"]}, names]
        fields["exclude"].update(names)
        schema["oneOf"] = [
            {"required": ["book_ids"], "maxProperties": 1},
            {"required": ["books"], "not": {"required": ["book_ids"]}},
        ]
        return schema

    def __post_init__(self):
        if (self.book_ids is None) == (self.books is None):
            raise ConfigError("scope", "set exactly one of book_ids and books")
        if self.book_ids is not None:
            if self.exclude is not None:
                raise ConfigError("scope.exclude", "requires books")
            if len(set(self.book_ids)) != len(self.book_ids) or any(
                not 0 < book < 2**63 for book in self.book_ids
            ):
                raise ConfigError("scope.book_ids", "book IDs must be positive and unique")
        for field, names in (("books", self.books), ("exclude", self.exclude)):
            if names is None or (field == "books" and names == ("*",)):
                continue
            if len(set(names)) != len(names) or not all(map(SLUG.fullmatch, names)):
                raise ConfigError(f"scope.{field}", "expected unique book slugs")
