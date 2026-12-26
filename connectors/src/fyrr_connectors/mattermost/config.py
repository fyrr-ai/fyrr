"""One Mattermost channel per source."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

ID = r"^[a-z0-9]{26}$"


class Settings(ConfigModel):
    api_endpoint: str = setting(description="Mattermost origin without /api/v4", pattern=ORIGIN)
    token: Secret = secret(description="Mattermost access token environment reference")


class Scope(ConfigModel):
    channel_id: str = setting(description="Public channel ID", pattern=ID)

    def __post_init__(self):
        if len(self.channel_id) != 26:
            raise ConfigError("scope.channel_id", "expected a Mattermost channel ID")
