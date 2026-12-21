"""Read-only Guru credentials for one collection."""

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

GURU_ID = "^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


class Profile(Principal):
    username: str = setting(description="Guru user login", pattern=r"^[^:\s@]+@[^:\s@]+$")
    user_token: Secret = secret(description="Personal Guru API token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    collection_token: Secret = secret(description="Guru read-only collection token")
    api_endpoint: str = setting(
        description="Guru API origin without the /api/v1 path",
        default="https://api.getguru.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(
            p.user_id != p.user_id.strip() or p.username != p.username.strip()
            for p in self.profiles
        ):
            raise ConfigError("settings.profiles", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({p.username.casefold() for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate Guru login")
        tokens = {self.collection_token, *(p.user_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    collection_id: str = setting(description="Guru collection UUID", pattern=GURU_ID)

    def __post_init__(self):
        if self.collection_id != self.collection_id.strip():
            raise ConfigError("scope.collection_id", "unexpected whitespace")
