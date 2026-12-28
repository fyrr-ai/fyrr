"""One Dropbox folder or tree per source."""

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

API = "https://api.dropboxapi.com"
CONTENT = "https://content.dropboxapi.com"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Dropbox OAuth access token")


class App(ConfigModel):
    client_id: str = setting(description="Dropbox app key", pattern="^[!-~]+$")
    client_secret: Secret = secret(description="Dropbox app secret")
    refresh_token: Secret = secret(description="Dropbox offline refresh token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret | None = secret(description="Dropbox OAuth access token", required=False)
    app: App | None = setting(description="Dropbox offline access", default=None)
    api_endpoint: str = setting(
        description="Dropbox API origin or a trusted proxy for both metadata and downloads",
        default=API,
        pattern=ORIGIN,
    )
    content_endpoint: str | None = setting(
        description="Trusted download origin, defaults to Dropbox or the configured API proxy",
        default=None,
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and self.api_endpoint != API:
            raise ConfigError("settings.api_endpoint", "use the default Dropbox endpoint with app")
        if self.app and self.content_endpoint not in (None, CONTENT):
            raise ConfigError(
                "settings.content_endpoint", "use the default Dropbox endpoint with app"
            )
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = [p.access_token for p in self.profiles]
        if self.app:
            tokens.extend((self.app.client_secret, self.app.refresh_token))
        elif self.access_token:
            tokens.append(self.access_token)
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(FileScope):
    folder_path: str | None = setting(
        default=None,
        description="Absolute Dropbox folder path below the token's root, e.g. /Team/Docs",
        pattern=r"^(/[^/\\\x00-\x1f]+)+$",
    )
    include_subfolders: bool = setting(
        description="Read the tree below the folder or token root", default=False
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "if": {
                "required": ["include_subfolders"],
                "properties": {"include_subfolders": {"const": True}},
            },
            "else": {"required": ["folder_path"]},
        }

    def __post_init__(self):
        if self.folder_path is None:
            if not self.include_subfolders:
                raise ConfigError("scope.folder_path", "required unless include_subfolders is true")
            return
        for part in self.folder_path.split("/")[1:]:
            if part.strip() in ("", ".", "..") or part != part.strip():
                raise ConfigError("scope.folder_path", "expected an explicit Dropbox folder path")
