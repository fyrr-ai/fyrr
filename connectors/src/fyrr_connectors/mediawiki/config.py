"""One wiki and an explicit set of public pages."""

from ..config import ConfigError, ConfigModel, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Wiki origin, e.g. https://en.wikipedia.org",
        pattern=r"^https?://[^/?#@\s]+$",
    )
    script_path: str = setting(
        description="Directory containing api.php and index.php, empty for the site root",
        default="/w",
        pattern=r"^(/[A-Za-z0-9_-]+)*$",
    )
    contact_email: str = setting(
        description="Public operator email sent in the bot's User-Agent",
        pattern=r"^[A-Za-z0-9_.+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$",
    )


class Scope(ConfigModel):
    page_ids: list[int] = setting(
        description="Unique numeric MediaWiki page IDs", min_items=1, max_items=256
    )

    def __post_init__(self):
        if len(set(self.page_ids)) != len(self.page_ids) or any(
            not 0 < page < 2**63 for page in self.page_ids
        ):
            raise ConfigError("scope.page_ids", "page IDs must be positive and unique")
