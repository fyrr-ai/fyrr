"""One Outlook mail folder in one explicitly selected mailbox."""

import re

from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting

_MAILBOX = r"^([0-9a-fA-F]{16}|[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})$"
MAIL_ID = r"^[A-Za-z0-9][A-Za-z0-9_+/-]*={0,2}$"


class Scope(ConfigModel):
    mailbox_id: str = setting(
        description="Microsoft Entra object UUID or personal Microsoft account ID",
        pattern=_MAILBOX,
    )
    folder_id: str = setting(
        description="Case-sensitive Graph mailFolder ID, not a display name or alias",
        pattern=MAIL_ID,
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )

    def __post_init__(self):
        if not re.fullmatch(_MAILBOX, self.mailbox_id):
            raise ConfigError("scope.mailbox_id", "expected a mailbox ID")
        if not re.fullmatch(MAIL_ID, self.folder_id):
            raise ConfigError("scope.folder_id", "expected a folder ID")
