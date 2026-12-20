"""One Confluence Data Center space."""

from .._atlassian_dc import Settings as Settings
from ..config import ConfigError, ConfigModel, setting


class Scope(ConfigModel):
    space_key: str = setting(description="Global space key", pattern=r"^[a-zA-Z0-9_]{1,255}$")

    def __post_init__(self):
        if self.space_key != self.space_key.strip():
            raise ConfigError("scope.space_key", "unexpected whitespace")
