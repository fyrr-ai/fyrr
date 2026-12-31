"""Credentials and scope for Miro."""

from .._profiles import AccessToken as Profile
from .._profiles import ProfiledSettings, profiles
from ..config import ORIGIN, ConfigModel, Secret, secret, setting


class Settings(ProfiledSettings):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Miro OAuth token with boards:read")
    api_endpoint: str = setting(
        description="Trusted Miro API origin without the version path",
        default="https://api.miro.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    board_id: str = setting(
        description="Board ID from its URL", pattern=r"^[a-zA-Z0-9_-]{1,128}={0,2}$"
    )
