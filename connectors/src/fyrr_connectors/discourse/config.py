"""One forum and an explicit choice of topics or categories."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, setting

SLUG = re.compile(r"[^\s/*?#]+")


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Discourse origin, e.g. https://meta.discourse.org",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    topic_ids: list[int] | None = setting(
        description="Unique numeric Discourse topic IDs", default=None, min_items=1, max_items=256
    )
    categories: list[str] | None = setting(
        description='Paths such as support or docs/internal, or ["*"] for public categories',
        default=None,
        min_items=1,
        max_items=256,
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["topic_ids"]}, {"required": ["categories"]}],
        }

    def __post_init__(self):
        if (self.topic_ids is None) == (self.categories is None):
            raise ConfigError("scope", "set exactly one of topic_ids and categories")
        if self.categories is not None:
            if tuple(self.categories) != ("*",) and (
                len(set(self.categories)) != len(self.categories)
                or any(
                    not SLUG.fullmatch(slug) for path in self.categories for slug in path.split("/")
                )
            ):
                raise ConfigError("scope.categories", 'use unique category paths or ["*"] alone')
        elif self.topic_ids is not None and (
            len(set(self.topic_ids)) != len(self.topic_ids)
            or any(not 0 < topic < 2**63 for topic in self.topic_ids)
        ):
            raise ConfigError("scope.topic_ids", "topic IDs must be positive and unique")
