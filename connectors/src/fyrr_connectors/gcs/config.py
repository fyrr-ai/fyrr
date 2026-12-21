"""One explicit Google Cloud Storage bucket and object prefix."""

import re

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting


class AccessToken(Principal):
    access_token: Secret = secret(description="Reader's Google Cloud Storage OAuth access token")


class Settings(ConfigModel):
    profiles: list[AccessToken] = profiles()
    access_token: Secret = secret(description="Google Cloud Storage OAuth access token")
    api_endpoint: str = setting(
        description="Google Cloud Storage JSON API origin",
        default="https://storage.googleapis.com",
        pattern=r"^https?://[^/?#@\\\s]+$",
    )

    def __post_init__(self):
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected an API origin")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [self.access_token, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


def valid_path(name: str) -> bool:
    # A trailing slash can denote a folder marker. Never normalize an object key.
    return (
        not re.search(r"[\\\x00-\x1f\x7f-\x9f\ud800-\udfff]|%(?:25|2[eEfF]|5[cC])", name)
        and len(name.encode()) <= 1024
        and all(
            part == part.strip() and part not in ("", ".", "..")
            for part in name.removesuffix("/").split("/")
        )
    )


class Scope(FileScope):
    bucket: str = setting(
        description="Bucket name without gs://",
        pattern=r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$",
    )
    prefix: str = setting(
        description="Literal object name prefix, e.g. team/docs/ for a folder and its subpaths",
        pattern=r"^.+$",
    )

    def __post_init__(self):
        if not self.bucket.isprintable() or not all(
            1 <= len(part) <= 63 for part in self.bucket.split(".")
        ):
            raise ConfigError("scope.bucket", "expected a bucket name")
        if not valid_path(self.prefix):
            raise ConfigError("scope.prefix", "expected an explicit object prefix")
