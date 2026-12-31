"""One Forgejo repository per source."""

from ..config import ORIGIN, ConfigModel, Secret, secret, setting
from ..gitea.config import Scope


class Settings(ConfigModel):
    token: Secret = secret(
        description="Forgejo personal access token with read:repository and read:issue scopes"
    )
    api_endpoint: str = setting(
        description="Forgejo origin without the /api/v1 path",
        default="https://codeberg.org",
        pattern=ORIGIN,
    )


__all__ = ["Scope", "Settings"]
