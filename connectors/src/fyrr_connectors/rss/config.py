"""One anonymous feed on a configured origin."""

from urllib.parse import unquote

from ..config import ConfigError, ConfigModel, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Feed origin without the path, e.g. https://example.org",
        pattern=r"^https?://[^/?#@\\\s\x00-\x1f\x7f]+$",
    )


class Scope(ConfigModel):
    feed_path: str = setting(
        description="Absolute feed path with optional query, e.g. /news.xml",
        pattern=r"^/(?:[^/#\\\s\x00-\x1f\x7f][^#\\\s\x00-\x1f\x7f]*)?$",
    )

    def __post_init__(self):
        path = unquote(self.feed_path.partition("?")[0])
        if any(part in (".", "..") for part in path.split("/")):
            raise ConfigError("scope.feed_path", "dot segments are not allowed")
