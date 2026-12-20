"""The `settings` and `scope` tables of a Notion source."""

from urllib.parse import urlsplit

from ..config import ConfigError, ConfigModel, Secret, secret, setting
from ..validate import MAX_READERS


class Profile(ConfigModel):
    user_id: str = setting(
        description="Notion owner ID of the personal access token",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    token: Secret = secret(description="Personal Notion token for this reader")


class Settings(ConfigModel):
    token: Secret = secret(
        description="Secret of the internal Notion integration the root pages are shared with"
    )
    api_endpoint: str = setting(
        description="Notion API base URL; change it only for a test fake or a proxy",
        default="https://api.notion.com",
        pattern="^https?://[^/?#]+$",
    )
    profiles: list[Profile] = setting(
        description="Verify each reader's access under their personal token in sync mode",
        default_factory=list,
        max_items=MAX_READERS,
    )

    def __post_init__(self):
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({self.token, *(p.token for p in self.profiles)}) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")
        if self.profiles:
            url = urlsplit(self.api_endpoint)
            if (
                not url.hostname
                or url.username is not None
                or "\\" in self.api_endpoint
                or (url.scheme != "https" and url.hostname not in ("localhost", "127.0.0.1", "::1"))
            ):
                raise ConfigError("settings.api_endpoint", "use an HTTPS origin or loopback")


class Scope(ConfigModel):
    root_pages: list[str] = setting(
        description="IDs of the pages whose subtrees are read, with or without dashes",
        min_items=1,
    )
