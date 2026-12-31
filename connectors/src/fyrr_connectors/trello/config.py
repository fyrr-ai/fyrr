"""Credentials and scope for Trello."""

from .._profiles import Principal, check_profiles, profiles
from ..config import ORIGIN, ConfigModel, Secret, secret, setting


class Profile(Principal):
    api_key: Secret = secret(description="Trello Power-Up API key")
    token: Secret = secret(description="Trello read-only token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_key: Secret = secret(description="Trello Power-Up API key")
    token: Secret = secret(description="Trello read-only token")
    api_endpoint: str = setting(
        description="Trusted Trello API origin without the version path",
        default="https://api.trello.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        check_profiles(
            self, message="use separate keys and tokens for each account", path="settings"
        )


class Scope(ConfigModel):
    board_id: str = setting(description="Full board ID", pattern=r"^[a-f0-9]{24}$")
