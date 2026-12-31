"""An IMAP login and selected folders."""

from .._profiles import Principal, check_profiles, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

_LOGIN = r"^[A-Za-z0-9._+@%-]+$"


class Login(Principal):
    username: str = setting(description="Reader's IMAP login", pattern=_LOGIN)
    password: Secret = secret(description="Reader's dedicated IMAP password")


class Settings(ConfigModel):
    profiles: list[Login] = profiles()
    host: str = setting(description="Trusted IMAPS hostname", pattern=r"^[A-Za-z0-9.-]+$")
    port: int = setting(description="Implicit TLS port", default=993, minimum=1, maximum=65535)
    username: str = setting(description="IMAP login", pattern=_LOGIN)
    password: Secret = secret(description="IMAP password or app password")

    def __post_init__(self):
        check_profiles(self, message="use a dedicated password for each account")


# Simple globs: * and ? only. A final newline must not match Python's $.
_NAME = r"^[ -!#-\[\]-~]+$(?!\n)"
_GLOB = r"^[ -!#-Z^-~]{1,512}$(?!\n)"


class Scope(
    ConfigModel,
    schema={
        "oneOf": [{"required": ["mailbox"]}, {"required": ["mailboxes"]}],
        "dependentRequired": {"exclude": ["mailboxes"]},
    },
):
    mailbox: str | None = setting(
        default=None,
        description="Exact IMAP mailbox name in ASCII or modified UTF-7",
        pattern=_NAME,
    )
    mailboxes: list[str] | None = setting(
        default=None,
        min_items=1,
        max_items=64,
        item_pattern=_GLOB,
        description="Folder names or simple globs",
    )
    exclude: list[str] | None = setting(
        default=None,
        min_items=1,
        max_items=64,
        item_pattern=_GLOB,
        description="Folder names or globs to omit",
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )

    def __post_init__(self):
        if (self.mailbox is None) == (self.mailboxes is None):
            raise ConfigError("scope", "set exactly one of mailbox or mailboxes")
        if self.exclude and not self.mailboxes:
            raise ConfigError("scope.exclude", "requires mailboxes")
