"""Cloud recordings from one host in one UTC calendar month."""

from datetime import date

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

_DATE = "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Zoom OAuth access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Zoom OAuth access token")
    api_endpoint: str = setting(
        description="Trusted Zoom API origin without the version path",
        default="https://api.zoom.us",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    host_id: str = setting(description="Zoom host user ID", pattern="^[A-Za-z0-9_-]{1,128}$")
    from_date: str = setting(description="First UTC day, YYYY-MM-DD", pattern=_DATE)
    to_date: str = setting(description="Last UTC day in the same month, YYYY-MM-DD", pattern=_DATE)

    def __post_init__(self):
        if self.host_id.lower() == "me" or self.host_id != self.host_id.strip():
            raise ConfigError("scope.host_id", "expected a stable Zoom user ID")
        try:
            start, end = date.fromisoformat(self.from_date), date.fromisoformat(self.to_date)
        except ValueError:
            raise ConfigError("scope", "expected valid UTC dates") from None
        if start > end or self.from_date[:7] != self.to_date[:7]:
            raise ConfigError("scope", "expected an ordered range in one calendar month")
