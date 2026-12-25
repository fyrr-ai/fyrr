"""One site and explicit pages or a scoped sitemap."""

import re

from ..config import ConfigError, ConfigModel, setting
from ..validate import MAX_ID_BYTES

_ORIGIN = (
    r"^(?:https://((?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,63})"
    r"|http://127\.0\.0\.1)(?::([1-9][0-9]{0,4}))?$"
)


class Settings(ConfigModel):
    api_endpoint: str = setting(
        description="HTTPS site origin without a trailing slash", pattern=_ORIGIN
    )

    def __post_init__(self):
        match = re.fullmatch(_ORIGIN, self.api_endpoint)
        if not match or int(match[2] or 443) > 65535:
            raise ConfigError("settings.api_endpoint", "invalid origin")
        host = match[1]
        if host and (len(host) > 253 or host.lower().endswith(".localhost")):
            raise ConfigError("settings.api_endpoint", "expected a public HTTPS origin")
        if not host and not match[2]:
            raise ConfigError("settings.api_endpoint", "loopback tests require a port")


def valid_path(path: str, *, discovered=False) -> bool:
    return bool(
        re.fullmatch(r"/[^\\?#\x00-\x1f\x7f-\x9f]*" if discovered else r"/[\w./~-]*", path)
        and path == path.rstrip()
        and "//" not in path
        and not {".", ".."}.intersection(path.replace("%2F", "/").split("/"))
        and len(path.encode()) <= MAX_ID_BYTES - len("web:")
    )


class Scope(ConfigModel):
    paths: list[str] | None = setting(
        description="Unique absolute page paths", default=None, min_items=1, max_items=256
    )
    sitemap: str | None = setting(description="Absolute sitemap path", default=None)
    prefixes: list[str] | None = setting(
        description="Allowed sitemap path prefixes", default=None, min_items=1, max_items=256
    )

    def __post_init__(self):
        if self.sitemap is None:
            if (
                not self.paths
                or self.prefixes
                or len(set(self.paths)) != len(self.paths)
                or not all(valid_path(path) for path in self.paths)
            ):
                raise ConfigError("scope.paths", "expected unique absolute page paths")
        elif (
            self.paths
            or not valid_path(self.sitemap)
            or not self.prefixes
            or not all(valid_path(path) for path in self.prefixes)
        ):
            raise ConfigError("scope.sitemap", "use a sitemap and absolute prefixes without paths")
