"""The token's view of one Paperless-ngx server."""

import re
from ipaddress import IPv4Address, IPv6Address
from urllib.parse import urlsplit

from ..config import ORIGIN, ConfigError, ConfigModel, NoConfig, Secret, secret, setting


class Settings(ConfigModel):
    api_endpoint: str = setting(description="Paperless-ngx origin without /api", pattern=ORIGIN)
    token: Secret = secret(description="Paperless-ngx API token environment reference")

    def __post_init__(self):
        try:
            url = urlsplit(self.api_endpoint)
            if (
                not re.fullmatch(ORIGIN, self.api_endpoint)
                or not url.hostname
                or url.port == 0
                or not re.fullmatch(
                    r"(?:\[[0-9a-fA-F:.]+\]|[a-zA-Z0-9.-]+)(?::[0-9]+)?", url.netloc
                )
            ):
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
