"""Cloud recordings from named Zoom hosts in a fixed or rolling UTC date range."""

from datetime import date

from .._profiles import AccessToken as Profile
from .._profiles import check_app_auth, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

HOST_ID = r"^(?![Mm][Ee]$)[A-Za-z0-9_-]{1,128}$(?!\n)"
_EMAIL = r"(?=.{1,254}$)[A-Za-z0-9_+'-]+(?:[.][A-Za-z0-9_+'-]+)*@[A-Za-z0-9-]+(?:[.][A-Za-z0-9-]+)+"
_HOST = rf"(?:{HOST_ID}|^{_EMAIL}$(?!\n))"
_DATE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$(?!\n)"


class App(ConfigModel):
    account_id: str = setting(description="Zoom account ID", pattern="^[A-Za-z0-9_-]+$")
    client_id: str = setting(description="Zoom client ID", pattern="^[A-Za-z0-9_-]+$")
    client_secret: Secret = secret(description="Zoom client secret")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret | None = secret(description="Zoom OAuth access token", required=False)
    app: App | None = setting(description="Zoom Server-to-Server OAuth app", default=None)
    api_endpoint: str = setting(
        description="Trusted Zoom API origin without the version path",
        default="https://api.zoom.us",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        check_app_auth(self, endpoint_error="use the default Zoom endpoint with app")


class Scope(
    ConfigModel,
    schema={
        "oneOf": [{"required": ["host_id"]}, {"required": ["hosts"]}],
        "if": {"required": ["since_days"]},
        "then": {"properties": {"from_date": False, "to_date": False}},
        "else": {"required": ["from_date", "to_date"]},
    },
):
    host_id: str | None = setting(description="Zoom host user ID", pattern=HOST_ID, default=None)
    hosts: list[str] | None = setting(
        description="Explicit Zoom host user IDs or email addresses",
        min_items=1,
        unique_items=True,
        item_pattern=_HOST,
        default=None,
    )
    since_days: int | None = setting(
        description="UTC days to keep, including today", minimum=1, maximum=365, default=None
    )
    from_date: str | None = setting(
        description="First UTC day, YYYY-MM-DD", pattern=_DATE, fmt="date", default=None
    )
    to_date: str | None = setting(
        description="Last UTC day in the same month, YYYY-MM-DD",
        pattern=_DATE,
        fmt="date",
        default=None,
    )

    def __post_init__(self):
        if (self.host_id is None) == (self.hosts is None):
            raise ConfigError("scope", "set exactly one of host_id or hosts")
        if self.hosts and len({h.lower() if "@" in h else h for h in self.hosts}) != len(
            self.hosts
        ):
            raise ConfigError("scope.hosts", "duplicate host")
        if self.since_days is not None:
            if self.from_date is not None or self.to_date is not None:
                raise ConfigError("scope", "set since_days instead of from_date and to_date")
            return
        if self.from_date is None or self.to_date is None:
            raise ConfigError("scope", "set since_days or both from_date and to_date")
        try:
            start, end = date.fromisoformat(self.from_date), date.fromisoformat(self.to_date)
        except ValueError:
            raise ConfigError("scope", "expected valid UTC dates") from None
        if start > end or self.from_date[:7] != self.to_date[:7]:
            raise ConfigError("scope", "expected an ordered range in one calendar month")
