"""An IMAP login and one selected mailbox."""

from .._profiles import Principal, profiles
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
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        passwords = {self.password, *(p.password for p in self.profiles)}
        if len(passwords) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated password for each account")


class Scope(ConfigModel):
    mailbox: str = setting(
        description="Exact IMAP mailbox name in ASCII or modified UTF-7",
        pattern=r"^[ -!#-\[\]-~]+$",
    )
    include_attachments: bool = setting(
        default=False, description="Extract text from named attachments with the documents extra"
    )
