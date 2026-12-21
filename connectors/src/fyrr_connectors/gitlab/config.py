"""One GitLab project per source."""

from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    token: Secret = secret(description="GitLab access token with read_api scope")
    api_endpoint: str = setting(
        description="GitLab origin without the /api/v4 path",
        default="https://gitlab.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")


class Scope(ConfigModel):
    project_id: int = setting(description="Numeric GitLab project ID", minimum=1)
