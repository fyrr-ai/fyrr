"""One Gmail label in a mailbox or a named Workspace group."""

import re

from .._google import GoogleSettings
from ..config import ORIGIN, ConfigError, ConfigModel, setting


class Settings(GoogleSettings):
    api_endpoint: str = setting(
        description="Trusted Gmail API origin without the version path",
        default="https://gmail.googleapis.com",
        pattern=ORIGIN,
    )


EXCLUDED = {"DRAFT", "SPAM", "TRASH"}
_LABEL = r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?"
_TEAM_EMAIL = (
    r"^(?=.{1,254}$)(?=.{1,64}@)"
    r"[a-zA-Z0-9_+'-]+(?:[.][a-zA-Z0-9_+'-]+)*@"
    rf"{_LABEL}(?:[.]{_LABEL})+$"
)


def address(value) -> bool:
    return isinstance(value, str) and re.fullmatch(_TEAM_EMAIL, value) is not None


class Scope(ConfigModel):
    account: str = setting(
        default="",
        description="Primary email address returned by the Gmail profile",
        pattern=r"^[A-Za-z0-9._+'-]+@[A-Za-z0-9.-]+$",
    )
    group: str | None = setting(
        default=None, description="Opt-in Workspace group email", pattern=_TEAM_EMAIL
    )
    admin: str | None = setting(
        default=None, description="Directory reader for the group", pattern=_TEAM_EMAIL
    )
    since_days: int | None = setting(
        default=None, minimum=1, maximum=365, description="Days of team mail to keep (default 30)"
    )
    label_id: str = setting(
        description="Case-sensitive Gmail label ID such as INBOX or Label_123",
        pattern=r"^[A-Za-z0-9_-]+$",
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )

    def __post_init__(self):
        if self.group is not None:
            if self.account or not address(self.group) or not address(self.admin):
                raise ConfigError("scope", "set group and admin email addresses instead of account")
        elif not self.account or self.admin is not None or self.since_days is not None:
            raise ConfigError("scope", "set account alone or group and admin for team mail")
        if self.account != self.account.strip() or self.label_id != self.label_id.strip():
            raise ConfigError("scope", "unexpected whitespace")
        if self.label_id in EXCLUDED:
            raise ConfigError("scope.label_id", "draft, spam and trash labels are excluded")
