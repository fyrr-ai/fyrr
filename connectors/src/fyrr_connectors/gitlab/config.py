"""One GitLab project or group per source."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    token: Secret = secret(description="GitLab access token with read_api scope")
    api_endpoint: str = setting(
        description="GitLab origin without the /api/v4 path",
        default="https://gitlab.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")


class Scope(ConfigModel):
    project_id: int | None = setting(
        description="Numeric GitLab project ID", minimum=1, default=None
    )
    group_id: int | None = setting(
        description="Numeric GitLab group ID, including subgroups", minimum=1, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {**super().json_schema(), "minProperties": 1, "maxProperties": 1}

    def __post_init__(self):
        if (self.project_id is None) == (self.group_id is None):
            raise ConfigError("scope", "set exactly one of project_id or group_id")
