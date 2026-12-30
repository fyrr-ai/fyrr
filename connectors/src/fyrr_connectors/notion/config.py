"""The `settings` and `scope` tables of a Notion source."""

import re
import uuid
from urllib.parse import parse_qs, urlsplit

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting
from ..validate import MAX_READERS


def ident(value: object) -> str:
    """The canonical (dashed) form of a Notion ID. Nothing else reaches a
    request path, a document ID or the cursor."""
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        raise ValueError("notion_id_invalid") from None


def _page_id(value: str) -> str:
    """Only configured page IDs can be links. Never follow one or use its host for API calls."""
    if "://" not in value:
        return ident(value)
    try:
        url = urlsplit(value)
    except ValueError:
        raise ValueError("notion_id_invalid") from None
    match = re.fullmatch(r"/(?:[a-zA-Z0-9_-]+/)?(?:[^/]+-)?([a-fA-F0-9]{32})/?", url.path)
    if (
        url.scheme != "https"
        or not re.fullmatch(
            r"(?:[a-z0-9][a-z0-9-]*\.)?notion\.(?:so|site)|app\.notion\.com", url.netloc.lower()
        )
        or re.search(r"[\s\\\x00-\x1f\x7f]", value)
        or not match
        or re.search(r"[a-fA-F0-9]{32}", url.path[: match.start(1)].replace("-", ""))
        or "p" in parse_qs(url.query, keep_blank_values=True)
    ):
        raise ValueError("notion_id_invalid")
    return ident(match[1])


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
        pattern=ORIGIN,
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


class Scope(ConfigModel):
    root_pages: tuple[str, ...] = setting(
        description="Page links or IDs to read, or * for all pages shared with the integration",
        min_items=1,
    )
    exclude: tuple[str, ...] | None = setting(
        description="Page links or IDs whose entire subtrees are excluded from a workspace",
        default=None,
    )

    @property
    def workspace(self) -> bool:
        return len(self.root_pages) == 1 and self.root_pages[0] == "*"

    def __post_init__(self):
        if self.workspace:
            object.__setattr__(self, "exclude", tuple(map(_page_id, self.exclude or ())))
            return
        if "*" in self.root_pages:
            raise ConfigError("scope.root_pages", "use * alone or list individual pages")
        if self.exclude is not None:
            raise ConfigError("scope.exclude", 'requires root_pages = ["*"]')
        object.__setattr__(self, "root_pages", tuple(dict.fromkeys(map(_page_id, self.root_pages))))
