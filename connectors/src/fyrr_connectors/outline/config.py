"""Outline API key and one collection per source."""

from ..config import ConfigError, ConfigModel, Secret, secret, setting

UUID = r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Outline origin without /api", pattern=r"^https?://[^/?#@\s]+$"
    )
    api_key: Secret = secret(
        description="Outline API key with documents.list and, for sync, documents.users access"
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")


class Scope(ConfigModel):
    collection_id: str = setting(description="Outline collection UUID", pattern=UUID)

    def __post_init__(self):
        if self.collection_id != self.collection_id.strip():
            raise ConfigError("scope.collection_id", "unexpected whitespace")
