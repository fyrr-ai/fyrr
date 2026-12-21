"""BookStack API credentials and explicit book scope."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    token_id: Secret = secret(description="BookStack API token ID")
    token_secret: Secret = secret(description="BookStack API token secret")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="BookStack origin without the /api path", pattern=r"^https?://[^/?#@\s]+$"
    )
    token_id: Secret = secret(description="BookStack API token ID")
    token_secret: Secret = secret(description="BookStack API token secret")

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        parts = [self.token_id, self.token_secret]
        for profile in self.profiles:
            parts.extend((profile.token_id, profile.token_secret))
        if len(set(parts)) != len(parts):
            raise ConfigError("settings", "use separate token IDs and secrets for each account")


class Scope(ConfigModel):
    book_ids: list[int] = setting(
        description="Numeric BookStack book IDs", min_items=1, max_items=256
    )

    def __post_init__(self):
        if len(set(self.book_ids)) != len(self.book_ids) or any(
            not 0 < book < 2**63 for book in self.book_ids
        ):
            raise ConfigError("scope.book_ids", "book IDs must be positive and unique")
