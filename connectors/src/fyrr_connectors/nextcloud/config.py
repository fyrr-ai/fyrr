"""One Nextcloud folder or a tree in the account's files."""

import re

from .._files import FileScope
from .._profiles import Principal, profiles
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
        if not self.api_endpoint.isprintable() or self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "expected a trusted origin")
        accounts: list[Settings | Profile] = [self, *self.profiles]
        if not all(valid_name(account.username) for account in accounts):
            raise ConfigError("settings.username", "expected a Nextcloud user ID")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        if len({a.username.casefold() for a in accounts}) != len(accounts):
            raise ConfigError("settings.profiles", "duplicate Nextcloud account")
        if len({a.app_password for a in accounts}) != len(accounts):
            raise ConfigError("settings.profiles", "use dedicated credentials for each account")


class Scope(FileScope):
    folder: str | None = setting(
        description="Folder relative to the user's files. Omit for the whole tree",
        pattern=r"^.{1,1024}$",
        default=None,
    )
    include_subfolders: bool = setting(
        description="Read the whole tree below the folder or files root", default=False
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "if": {
                "required": ["include_subfolders"],
                "properties": {"include_subfolders": {"const": True}},
            },
            "else": {"required": ["folder"]},
        }

    def __post_init__(self):
        if self.folder is None:
            if not self.include_subfolders:
                raise ConfigError("scope.folder", "required unless include_subfolders is true")
        elif not all(valid_name(part) for part in self.folder.split("/")):
            raise ConfigError("scope.folder", "expected a relative Nextcloud folder path")
