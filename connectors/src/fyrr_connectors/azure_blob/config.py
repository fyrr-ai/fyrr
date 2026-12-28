"""One explicit Azure Blob container and literal prefix per source."""

import re

from .._files import FileScope
from .._graph import App
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


def safe_path(path: str) -> bool:
    # Only literal path segments. Reject escape sequences that a proxy could decode again.
    return (
        len(path) <= 1024
        and not re.search(r"[\\\x00-\x1f\x7f-\x9f]|%(25|2[eEfF]|5[cC])", path)
        and all(
            part not in ("", ".", "..") and part == part.strip()
            for part in path.removesuffix("/").split("/")
        )
    )


class AccessToken(Principal):
    access_token: Secret = secret(
        description="Reader's Microsoft Entra access token for Azure Storage"
    )


class Settings(ConfigModel):
    profiles: list[AccessToken] = profiles()
    api_endpoint: str = setting(
        description="Azure Blob service origin for the storage account",
        pattern=ORIGIN,
    )
    access_token: Secret | None = secret(
        description="Microsoft Entra access token for Azure Storage", required=False
    )
    app: App | None = setting(description="Microsoft Entra app registration", default=None)

    def __post_init__(self):
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and not re.fullmatch(
            r"https://[a-z0-9]{3,24}\.(?:blob\.core\.windows|z(?:[1-9]|[1-4][0-9]|50)\.blob\.storage\.azure)\.net",
            self.api_endpoint,
        ):
            raise ConfigError(
                "settings.api_endpoint", "use an Azure Blob account endpoint with app"
            )
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected an API origin")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        content = self.app.client_secret if self.app else self.access_token
        tokens = [content, *(p.access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(FileScope):
    container: str = setting(
        description="Azure Blob container name",
        pattern=r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$",
    )
    prefix: str = setting(
        description="Case-sensitive blob prefix, e.g. team/docs/",
        pattern=r"^.+$",
    )

    def __post_init__(self):
        if "--" in self.container or not self.container.isprintable():
            raise ConfigError("scope.container", "expected an Azure container name")
        if not safe_path(self.prefix):
            raise ConfigError("scope.prefix", "expected an explicit Azure Blob prefix")
