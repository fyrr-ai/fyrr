"""One wiki and an explicit set of pages or namespaces."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Wiki origin, e.g. https://en.wikipedia.org",
        pattern=ORIGIN,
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


class BotSettings(Settings):
    username: str = setting(
        description="Login name from Special:BotPasswords, e.g. Reader@fyrr",
        pattern=r"^[^@\r\n]+@[^@\r\n]+$",
    )
    password: Secret = secret(description="MediaWiki bot password")


class Scope(ConfigModel):
    page_ids: list[int] | None = setting(
        description="Unique numeric MediaWiki page IDs", min_items=1, max_items=256, default=None
    )
    namespaces: list[int] | None = setting(
        description="Namespace IDs to scan for non-redirect pages (0 for articles)",
        min_items=1,
        default=None,
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [{"required": ["page_ids"]}, {"required": ["namespaces"]}]
        namespaces = schema["properties"]["namespaces"]
        namespaces["uniqueItems"] = True
        namespaces["items"]["minimum"] = 0
        return schema

    def __post_init__(self):
        if self.namespaces is not None and self.page_ids is None:
            if len(set(self.namespaces)) != len(self.namespaces) or min(self.namespaces) < 0:
                raise ConfigError(
                    "scope.namespaces", "namespace IDs must be non-negative and unique"
                )
            return
        if self.page_ids is None or self.namespaces is not None:
            raise ConfigError("scope", "set exactly one of page_ids or namespaces")
        if len(set(self.page_ids)) != len(self.page_ids) or any(
            not 0 < page < 2**63 for page in self.page_ids
        ):
            raise ConfigError("scope.page_ids", "page IDs must be positive and unique")
