"""One Discord guild text channel per source."""

import re

from ..config import ConfigError, ConfigModel, Secret, secret, setting

SNOWFLAKE = r"^[1-9][0-9]{0,19}$"


class Settings(ConfigModel):
    bot_token: Secret = secret(description="Discord bot token environment reference")
    api_endpoint: str = setting(
        description="Trusted Discord origin without the API path",
        default="https://discord.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )


class Scope(ConfigModel):
    guild_id: str = setting(description="Discord server ID", pattern=SNOWFLAKE)
    channel_id: str = setting(description="Discord guild text channel ID", pattern=SNOWFLAKE)
    user_ids: list[str] = setting(
        description="Discord user IDs to check for channel history access in sync mode",
        default_factory=list,
        max_items=64,
    )

    def __post_init__(self):
        for name, value in (("guild_id", self.guild_id), ("channel_id", self.channel_id)):
            if not re.fullmatch(SNOWFLAKE, value) or int(value) >= 1 << 64:
                raise ConfigError(f"scope.{name}", "expected a Discord ID")
        if len(set(self.user_ids)) != len(self.user_ids) or any(
            not re.fullmatch(SNOWFLAKE, uid) or int(uid) >= 1 << 64 for uid in self.user_ids
        ):
            raise ConfigError("scope.user_ids", "expected unique Discord user IDs")
