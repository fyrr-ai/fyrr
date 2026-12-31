"""A trusted SMB endpoint and a directory or tree in a share."""

import re

from .._files import SubtreeScope
from .._profiles import Principal, check_profiles, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


def listed_name(name: str) -> bool:
    """A name a server may list: no separator, stream, wildcard or control character."""
    return 0 < len(name.encode("utf-16-le")) <= 510 and not re.search(
        r'[\x00-\x1f\x7f-\x9f/\\:*?"<>|]', name
    )


def valid_name(name: str) -> bool:
    return (
        listed_name(name) and name.isprintable() and name == name.strip() and not name.endswith(".")
    )


class Profile(Principal):
    username: str = setting(description="SMB account", pattern=r"^\S.{0,254}$")
    password: Secret = secret(description="SMB password")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    host: str = setting(
        description="Trusted SMB server name or IPv4 address",
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}$",
    )
    port: int = setting(description="SMB TCP port", default=445, minimum=1, maximum=65535)
    username: str = setting(description="SMB account", pattern=r"^\S.{0,254}$")
    password: Secret = secret(description="SMB password")

    def __post_init__(self):
        accounts: list[Settings | Profile] = [self, *self.profiles]
        check_profiles(self, message="use a dedicated SMB account for each reader")
        if len({a.username.strip().casefold() for a in accounts}) != len(accounts):
            raise ConfigError("settings.profiles", "use a dedicated SMB account for each reader")
        if not self.host.isprintable() or any(not a.username.isprintable() for a in accounts):
            raise ConfigError("settings", "expected a printable server and account name")


class Scope(SubtreeScope):
    _folder_field = "folder"
    share: str = setting(description="Disk share name", pattern=r"^.{1,80}$")
    folder: str | None = setting(
        description="Directory directly under the share. Omit for the whole tree",
        pattern=r"^.{1,255}$",
        default=None,
    )

    def __post_init__(self):
        super().__post_init__()
        if not valid_name(self.share) or self.share.upper() == "IPC$":
            raise ConfigError("scope.share", "expected a disk share name")
        if self.folder is not None and not valid_name(self.folder):
            raise ConfigError("scope.folder", "expected a directory name")
