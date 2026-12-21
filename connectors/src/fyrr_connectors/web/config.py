"""One site and a bounded list of unambiguous page paths."""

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


class Scope(ConfigModel):
    paths: list[str] = setting(description="Unique absolute page paths", min_items=1, max_items=256)

    def __post_init__(self):
        if len(set(self.paths)) != len(self.paths) or any(
            not re.fullmatch(r"/[\w./~-]*", path)
            or "//" in path
            or {".", ".."}.intersection(path.split("/"))
            or len(path.encode()) > MAX_ID_BYTES - len("web:")
            for path in self.paths
        ):
            raise ConfigError("scope.paths", "expected unique absolute page paths")
