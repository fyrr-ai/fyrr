"""Zulip bot credentials and one channel per source."""

from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Zulip organization origin without the /api/v1 path",
        pattern=r"^https?://[^/?#@\s]+$",
    )
    bot_email: str = setting(description="Zulip bot email address", pattern=r"^[^:@\s]+@[^:@\s]+$")
    api_key: Secret = secret(description="Zulip bot API key")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if self.bot_email != self.bot_email.strip():
            raise ConfigError("settings.bot_email", "unexpected whitespace")


class Scope(ConfigModel):
    stream_id: int = setting(description="Numeric Zulip channel ID", minimum=1, maximum=2**63 - 1)
