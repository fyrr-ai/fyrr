"""The token's view of one Paperless-ngx server."""

import re
from ipaddress import IPv4Address, IPv6Address
from urllib.parse import urlsplit

from ..config import ConfigError, ConfigModel, NoConfig, Secret, secret, setting

# Config check uses the published schema without constructing Settings.
_ORIGIN = (
    r"^(?:https://(?:\[[0-9a-fA-F:.]+\]|[a-zA-Z0-9.-]+)"
    r"|http://(?:[Ll][Oo][Cc][Aa][Ll][Hh][Oo][Ss][Tt]|127\.0\.0\.1|\[::1\]))"
    r"(?::(?:[1-9][0-9]{0,3}|[1-5][0-9]{4}|6[0-4][0-9]{3}"
    r"|65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5]))?$"
)


class Settings(ConfigModel):
    api_endpoint: str = setting(description="Paperless-ngx origin without /api", pattern=_ORIGIN)
    token: Secret = secret(description="Paperless-ngx API token environment reference")

    def __post_init__(self):
        try:
            url = urlsplit(self.api_endpoint)
            if not re.fullmatch(_ORIGIN, self.api_endpoint) or not url.hostname or url.port == 0:
                raise ValueError
            if url.netloc.startswith("["):
                IPv6Address(url.hostname)
            elif re.fullmatch(r"[0-9]+|0[xX][0-9a-fA-F]*", url.hostname.rstrip(".").split(".")[-1]):
                IPv4Address(url.hostname)
            else:
                import idna

                idna.encode(url.hostname)
        except ValueError:
            raise ConfigError("settings.api_endpoint", "expected a server origin") from None


Scope = NoConfig
