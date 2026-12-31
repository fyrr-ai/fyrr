"""One Microsoft Teams channel, one team or a selection of public teams."""

from .._graph import GUID
from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting


class Scope(ConfigModel):
    team_id: str | None = setting(
        default=None, description="Microsoft Teams team UUID", pattern=GUID
    )
    channel_id: str | None = setting(
        default=None,
        description="Microsoft Teams channel ID, without URL encoding",
        pattern=r"^19:[A-Za-z0-9_-]+@thread\.(tacv2|skype)$",
    )
    teams: tuple[str, ...] | None = setting(
        default=None, min_items=1, description="Public team names with optional * wildcards"
    )
    exclude: tuple[str, ...] | None = setting(
        default=None, description="Team names to omit, with optional * wildcards"
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["team_id"]}, {"required": ["teams"]}],
            "dependentRequired": {"channel_id": ["team_id"], "exclude": ["teams"]},
        }

    def __post_init__(self):
        if (self.team_id is None) == (self.teams is None):
            raise ConfigError("scope", "set exactly one of team_id or teams")
        if self.channel_id is not None and self.team_id is None:
            raise ConfigError("scope.channel_id", "requires team_id")
        if self.exclude is not None and self.teams is None:
            raise ConfigError("scope.exclude", "requires teams")
        for value in (self.team_id, self.channel_id, *(self.teams or ()), *(self.exclude or ())):
            if value is not None and (not value or value != value.strip()):
                raise ConfigError("scope", "empty value or unexpected whitespace")
