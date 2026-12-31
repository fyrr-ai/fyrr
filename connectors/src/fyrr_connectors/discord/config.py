"""One text channel or a selection of Discord guild channels."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

SNOWFLAKE = r"^[1-9][0-9]{0,19}$"


class Settings(ConfigModel):
    bot_token: Secret = secret(description="Discord bot token environment reference")
    api_endpoint: str = setting(
        description="Trusted Discord origin without the API path",
        default="https://discord.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    guild_id: str = setting(description="Discord server ID", pattern=SNOWFLAKE)
    channel_id: str | None = setting(
        description="Discord guild text channel ID", pattern=SNOWFLAKE, default=None
    )
    include: tuple[str, ...] | None = setting(
        description="Channel IDs or name globs", min_items=1, max_items=64, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Excluded channel IDs or name globs", max_items=64, default=None
    )
    user_ids: list[str] = setting(
        description="Discord user IDs to check for channel history access in sync mode",
        default_factory=list,
        max_items=64,
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [
            {"required": ["channel_id"]},
            {"required": ["include"]},
        ]
        schema["not"] = {"required": ["channel_id", "exclude"]}
        for field in ("include", "exclude"):
            schema["properties"][field]["items"].update(
                {"minLength": 1, "maxLength": 128, "not": {"pattern": r"[\u0000/\\\[\]]"}}
            )
        return schema

    def __post_init__(self):
        if self.channel_id is None:
            if not self.include:
                raise ConfigError("scope", "set channel_id or include")
        elif self.include is not None or self.exclude is not None:
            raise ConfigError("scope", "channel_id cannot be combined with include or exclude")
        for field, values in (("include", self.include or ()), ("exclude", self.exclude or ())):
            if any(not v or len(v) > 128 or any(c in v for c in "\x00/\\[]") for v in values):
                raise ConfigError(f"scope.{field}", "expected channel IDs or simple name globs")
        for name, value in (("guild_id", self.guild_id), ("channel_id", self.channel_id)):
            if value is None:
                continue
            if not re.fullmatch(SNOWFLAKE, value) or int(value) >= 1 << 64:
                raise ConfigError(f"scope.{name}", "expected a Discord ID")
        if len(set(self.user_ids)) != len(self.user_ids) or any(
            not re.fullmatch(SNOWFLAKE, uid) or int(uid) >= 1 << 64 for uid in self.user_ids
        ):
            raise ConfigError("scope.user_ids", "expected unique Discord user IDs")
