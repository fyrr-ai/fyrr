"""One Box folder or the tree below it."""

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Box OAuth access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(description="Box OAuth access token")
    api_endpoint: str = setting(
        description="Trusted Box API origin without the version path",
        default="https://api.box.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(FileScope):
    folder_id: str | None = setting(
        description="Box folder ID. Omit for the whole tree",
        default=None,
        pattern="^[1-9][0-9]*$",
    )
    include_subfolders: bool = setting(
        description="Read the tree below the folder or account root", default=False
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "if": {
                "required": ["include_subfolders"],
                "properties": {"include_subfolders": {"const": True}},
            },
            "else": {"required": ["folder_id"]},
        }

    def __post_init__(self):
        if self.folder_id is None:
            if not self.include_subfolders:
                raise ConfigError("scope.folder_id", "required unless include_subfolders is true")
        elif self.folder_id != self.folder_id.strip():
            raise ConfigError("scope.folder_id", "unexpected whitespace")
