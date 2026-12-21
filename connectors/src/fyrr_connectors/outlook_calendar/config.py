"""One Outlook calendar within explicit UTC dates."""

from datetime import date

from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

_DATE = "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"


class Scope(ConfigModel):
    owner_id: str = setting(
        description="Microsoft Entra object ID of the calendar owner",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    calendar_id: str = setting(
        description="Case-sensitive Graph calendar ID in the owner mailbox",
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_+/-]*={0,2}$",
    )
    start_date: str = setting(description="First included UTC date, YYYY-MM-DD", pattern=_DATE)
    end_date: str = setting(description="First excluded UTC date, YYYY-MM-DD", pattern=_DATE)

    def __post_init__(self):
        if self.owner_id != self.owner_id.strip() or self.calendar_id != self.calendar_id.strip():
            raise ConfigError("scope", "unexpected whitespace")
        try:
            days = (date.fromisoformat(self.end_date) - date.fromisoformat(self.start_date)).days
        except ValueError:
            raise ConfigError("scope", "expected valid UTC dates") from None
        if not 1 <= days <= 366:
            raise ConfigError("scope", "expected a range of 1 to 366 days")
