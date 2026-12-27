"""One Granola API key, optionally narrowed to a space or folder."""

from ..config import ORIGIN, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    api_token: Secret = secret(description="Granola API key")
    api_endpoint: str = setting(
        description="Trusted Granola API origin without /v1",
        default="https://public-api.granola.ai",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    space_id: str | None = setting(
        description="Granola space ID", default=None, pattern="^[Ss][Pp][Aa]_[a-zA-Z0-9]{14}$"
    )
    folder_id: str | None = setting(
        description="Granola folder ID, including child folders",
        default=None,
        pattern="^[Ff][Oo][Ll]_[a-zA-Z0-9]{14}$",
    )
