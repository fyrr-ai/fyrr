"""One explicit Azure Blob container and literal prefix per source."""

import re

from .._files import FileScope
from .._graph import App
from .._profiles import AccessToken, check_app_auth, profiles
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
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected an API origin")
        check_app_auth(
            self,
            endpoint_error="use an Azure Blob account endpoint with app",
            endpoint_pattern=r"https://[a-z0-9]{3,24}\.(?:blob\.core\.windows|z(?:[1-9]|[1-4][0-9]|50)\.blob\.storage\.azure)\.net",
        )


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
