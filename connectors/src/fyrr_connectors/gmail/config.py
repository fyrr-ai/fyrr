"""One Gmail label in one explicitly selected mailbox."""

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Gmail OAuth token for this mailbox")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Gmail OAuth access token with gmail.readonly")
    api_endpoint: str = setting(
        description="Trusted Gmail API origin without the version path",
        default="https://gmail.googleapis.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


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
