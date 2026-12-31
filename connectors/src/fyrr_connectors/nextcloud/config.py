"""One Nextcloud folder or a tree in the account's files."""

import re

from .._files import SubtreeScope
from .._profiles import Principal, check_profiles, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


def valid_name(name: str) -> bool:
    return (
        name not in ("", ".", "..")
        and name == name.strip()
        and name.isprintable()
        and not re.search(r"[/\\]|%[0-9a-fA-F]{2}", name)
    )


class Profile(Principal):
    username: str = setting(description="Nextcloud user ID", pattern=r"^[^:/\\]{1,255}$")
    app_password: Secret = secret(description="Nextcloud app password")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="Nextcloud HTTPS origin",
        pattern=r"^(?:https://(?:[a-zA-Z0-9.-]+|\[[0-9a-fA-F:]+\])"
        r"|http://(?:[Ll][Oo][Cc][Aa][Ll][Hh][Oo][Ss][Tt]|127\.0\.0\.1|\[::1\]))(?::[0-9]{1,5})?$",
    )
    username: str = setting(description="Nextcloud user ID", pattern=r"^[^:/\\]{1,255}$")
    app_password: Secret = secret(description="Nextcloud app password")

    def __post_init__(self):
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected a trusted origin")
        accounts: list[Settings | Profile] = [self, *self.profiles]
        if not all(valid_name(account.username) for account in accounts):
            raise ConfigError("settings.username", "expected a Nextcloud user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({a.username.casefold() for a in accounts}) != len(accounts):
            raise ConfigError("settings.profiles", "duplicate Nextcloud account")
        check_profiles(self, message="use dedicated credentials for each account")


class Scope(SubtreeScope):
    _folder_field = "folder"
    folder: str | None = setting(
        description="Folder relative to the user's files. Omit for the whole tree",
        pattern=r"^.{1,1024}$",
        default=None,
    )

    def __post_init__(self):
        super().__post_init__()
        if self.folder is not None and not all(valid_name(part) for part in self.folder.split("/")):
            raise ConfigError("scope.folder", "expected a relative Nextcloud folder path")
