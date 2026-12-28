"""One Shortcut workspace."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

_SLUG = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$"


class Settings(ConfigModel):
    api_token: Secret = secret(description="Shortcut API token environment reference")
    api_endpoint: str = setting(
        description="Shortcut API, trusted proxy or loopback test origin",
        default="https://api.app.shortcut.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    workspace: str = setting(
        description="Workspace name in the address, after https://app.shortcut.com/", pattern=_SLUG
    )
    include_archived: bool = setting(
        description="Include archived stories and epics", default=False
    )

    def __post_init__(self):
        if not re.fullmatch(_SLUG, self.workspace):
            raise ConfigError("scope.workspace", "expected a workspace name")
