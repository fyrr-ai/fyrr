"""One Outlook mail folder in a selected mailbox or Entra group."""

import re

from .._graph import GUID
from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

_MAILBOX = r"^([0-9a-fA-F]{16}|[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})$"
MAIL_ID = r"^[A-Za-z0-9][A-Za-z0-9_+/-]*={0,2}$"


class Scope(ConfigModel):
    mailbox_id: str | None = setting(
        default=None,
        description="Microsoft Entra object UUID or personal Microsoft account ID",
        pattern=_MAILBOX,
    )
    group_id: str | None = setting(
        default=None, description="Opt-in Entra group object UUID", pattern=GUID
    )
    since_days: int | None = setting(
        default=None, minimum=1, maximum=365, description="Days of team mail to keep (default 30)"
    )
    folder_id: str = setting(
        description="Graph mailFolder ID or inbox for team mail",
        pattern=MAIL_ID,
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )

    def __post_init__(self):
        if (self.mailbox_id is None) == (self.group_id is None):
            raise ConfigError("scope", "set exactly one of mailbox_id or group_id")
        if self.group_id is not None and not re.fullmatch(GUID, self.group_id):
            raise ConfigError("scope.group_id", "expected a group UUID")
        if self.group_id is None and self.since_days is not None:
            raise ConfigError("scope.since_days", "requires group_id")
        if self.mailbox_id is not None and not re.fullmatch(_MAILBOX, self.mailbox_id):
            raise ConfigError("scope.mailbox_id", "expected a mailbox ID")
        if not re.fullmatch(MAIL_ID, self.folder_id):
            raise ConfigError("scope.folder_id", "expected a folder ID")
