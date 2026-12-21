"""One forum and an explicit set of public topics."""

from ..config import ConfigError, ConfigModel, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="Discourse origin, e.g. https://meta.discourse.org",
        pattern=r"^https?://[^/?#@\s]+$",
    )


class Scope(ConfigModel):
    topic_ids: list[int] = setting(
        description="Unique numeric Discourse topic IDs", min_items=1, max_items=256
    )

    def __post_init__(self):
        if len(set(self.topic_ids)) != len(self.topic_ids) or any(
            not 0 < topic < 2**63 for topic in self.topic_ids
        ):
            raise ConfigError("scope.topic_ids", "topic IDs must be positive and unique")
