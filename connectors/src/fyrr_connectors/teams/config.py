"""One Microsoft Teams channel or all standard channels of a team."""

from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting


class Scope(ConfigModel):
    team_id: str = setting(
        description="Microsoft Teams team UUID",
        pattern=r"^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$",
    )
    channel_id: str | None = setting(
        default=None,
        description="Microsoft Teams channel ID, without URL encoding",
        pattern=r"^19:[A-Za-z0-9_-]+@thread\.(tacv2|skype)$",
    )

    def __post_init__(self):
        if self.team_id != self.team_id.strip() or (
            self.channel_id is not None and self.channel_id != self.channel_id.strip()
        ):
            raise ConfigError("scope", "unexpected whitespace")
