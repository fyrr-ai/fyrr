"""Zulip bot credentials and channel selection."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Zulip organization origin without the /api/v1 path",
        pattern=ORIGIN,
    )
    bot_email: str = setting(description="Zulip bot email address", pattern=r"^[^:@\s]+@[^:@\s]+$")
    api_key: Secret = secret(description="Zulip bot API key")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if self.bot_email != self.bot_email.strip():
            raise ConfigError("settings.bot_email", "unexpected whitespace")


class Scope(ConfigModel):
    stream_id: int | None = setting(
        description="Numeric Zulip channel ID", minimum=1, maximum=2**63 - 1, default=None
    )
    include: tuple[str, ...] | None = setting(
        description="Channel IDs or name globs", min_items=1, max_items=64, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Excluded channel IDs or name globs", max_items=64, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [
            {"required": ["stream_id"], "maxProperties": 1},
            {"required": ["include"], "not": {"required": ["stream_id"]}},
        ]
        for field in ("include", "exclude"):
            schema["properties"][field]["items"].update(
                {"minLength": 1, "maxLength": 128, "not": {"pattern": r"[\u0000\[\]]"}}
            )
        return schema

    def __post_init__(self):
        if self.stream_id is not None:
            if self.include is not None or self.exclude is not None:
                raise ConfigError("scope", "stream_id must stand alone")
            return
        if not self.include:
            raise ConfigError("scope", "set stream_id or include")
        for field, values in (("include", self.include), ("exclude", self.exclude or ())):
            if any(not 1 <= len(v) <= 128 or any(c in v for c in "\0[]") for v in values):
                raise ConfigError(f"scope.{field}", "expected channel IDs or simple name globs")
