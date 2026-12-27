"""One Gmail label in one explicitly selected mailbox."""

from .._google import GoogleSettings
from ..config import ORIGIN, ConfigError, ConfigModel, setting


class Settings(GoogleSettings):
    api_endpoint: str = setting(
        description="Trusted Gmail API origin without the version path",
        default="https://gmail.googleapis.com",
        pattern=ORIGIN,
    )


EXCLUDED = {"DRAFT", "SPAM", "TRASH"}


class Scope(ConfigModel):
    account: str = setting(
        description="Primary email address returned by the Gmail profile",
        pattern=r"^[A-Za-z0-9._+'-]+@[A-Za-z0-9.-]+$",
    )
    label_id: str = setting(
        description="Case-sensitive Gmail label ID such as INBOX or Label_123",
        pattern=r"^[A-Za-z0-9_-]+$",
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )

    def __post_init__(self):
        if self.account != self.account.strip() or self.label_id != self.label_id.strip():
            raise ConfigError("scope", "unexpected whitespace")
        if self.label_id in EXCLUDED:
            raise ConfigError("scope.label_id", "draft, spam and trash labels are excluded")
