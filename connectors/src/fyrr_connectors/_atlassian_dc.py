"""Common settings for Atlassian Data Center deployments."""

from ._profiles import ApiToken, ProfiledSettings, profiles
from .config import ORIGIN, Secret, secret, setting


class Settings(ProfiledSettings):
    profiles: list[ApiToken] = profiles()
    api_endpoint: str = setting(
        description="Trusted HTTPS origin of the Data Center deployment",
        pattern=ORIGIN,
    )
    api_token: Secret = secret(description="Personal access token for a read-only service account")
    context_path: str = setting(
        description="Application context path such as /jira, empty for root deployments",
        pattern=r"^(/[A-Za-z0-9_-]+)*$",
        default="",
    )
