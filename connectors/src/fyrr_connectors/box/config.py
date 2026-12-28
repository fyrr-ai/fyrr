"""One Box folder or the tree below it."""

from typing import Literal

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Box OAuth access token")


class App(ConfigModel):
    client_id: str = setting(description="Box client ID", pattern="^[!-~]+$")
    client_secret: Secret = secret(description="Box client secret")
    subject_type: Literal["enterprise", "user"] = setting(description="Box account type")
    subject_id: str = setting(description="Box enterprise or user ID", pattern="^[1-9][0-9]*$")

    def __post_init__(self):
        if self.subject_id != self.subject_id.strip():
            raise ConfigError("settings.app.subject_id", "expected a numeric Box ID")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret | None = secret(description="Box OAuth access token", required=False)
    app: App | None = setting(description="Box Client Credentials Grant app", default=None)
    api_endpoint: str = setting(
        description="Trusted Box API origin without the version path",
        default="https://api.box.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and self.api_endpoint != type(self).api_endpoint:
            raise ConfigError("settings.api_endpoint", "use the default Box endpoint with app")
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        content = self.app.client_secret if self.app else self.access_token
        tokens = {content, *(p.access_token for p in self.profiles)}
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
