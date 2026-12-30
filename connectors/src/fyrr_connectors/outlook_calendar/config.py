"""One Outlook calendar or the default calendars of an Entra group."""

import re
from datetime import date

from .._graph import GUID
from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

_DATE = "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"


class Scope(ConfigModel):
    owner_id: str | None = setting(
        default=None,
        description="Microsoft Entra object ID of the calendar owner",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    calendar_id: str | None = setting(
        default=None,
        description="Case-sensitive Graph calendar ID in the owner mailbox",
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_+/-]*={0,2}$",
    )
    start_date: str | None = setting(
        default=None, description="First included UTC date, YYYY-MM-DD", pattern=_DATE
    )
    end_date: str | None = setting(
        default=None, description="First excluded UTC date, YYYY-MM-DD", pattern=_DATE
    )

    group_id: str | None = setting(
        default=None, description="Entra group object UUID", pattern=GUID
    )
    since_days: int | None = setting(
        default=None,
        minimum=1,
        maximum=365,
        description="Days of team calendar history (default 90)",
    )

    def __post_init__(self):
        if self.group_id is not None:
            if not re.fullmatch(GUID, self.group_id):
                raise ConfigError("scope.group_id", "expected a group UUID")
            if any((self.owner_id, self.calendar_id, self.start_date, self.end_date)):
                raise ConfigError("scope", "group_id replaces owner_id, calendar_id and dates")
            return
        if self.since_days is not None:
            raise ConfigError("scope.since_days", "requires group_id")
        if not (self.owner_id and self.calendar_id and self.start_date and self.end_date):
            raise ConfigError("scope", "set owner_id, calendar_id, start_date and end_date")
        if self.owner_id != self.owner_id.strip() or self.calendar_id != self.calendar_id.strip():
            raise ConfigError("scope", "unexpected whitespace")
        try:
            days = (date.fromisoformat(self.end_date) - date.fromisoformat(self.start_date)).days
        except ValueError:
            raise ConfigError("scope", "expected valid UTC dates") from None
        if not 1 <= days <= 366:
            raise ConfigError("scope", "expected a range of 1 to 366 days")
