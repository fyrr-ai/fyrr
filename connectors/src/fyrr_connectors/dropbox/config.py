"""One explicit Dropbox folder per source."""

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

API = "https://api.dropboxapi.com"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Dropbox OAuth access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Dropbox OAuth access token")
    api_endpoint: str = setting(
        description="Dropbox API origin or a trusted proxy for both metadata and downloads",
        default=API,
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [self.access_token, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(FileScope):
    folder_path: str = setting(
        description="Absolute Dropbox folder path below the token's root, e.g. /Team/Docs",
        pattern=r"^(/[^/\\\x00-\x1f]+)+$",
    )

    def __post_init__(self):
        for part in self.folder_path.split("/")[1:]:
            if part.strip() in ("", ".", "..") or part != part.strip():
                raise ConfigError("scope.folder_path", "expected an explicit Dropbox folder path")
