"""One Dropbox folder or tree per source."""

from .._files import SubtreeScope
from .._profiles import AccessToken as Profile
from .._profiles import check_app_auth, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

API = "https://api.dropboxapi.com"
CONTENT = "https://content.dropboxapi.com"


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
        if self.app and self.content_endpoint not in (None, CONTENT):
            raise ConfigError(
                "settings.content_endpoint", "use the default Dropbox endpoint with app"
            )
        check_app_auth(self, endpoint_error="use the default Dropbox endpoint with app")


class Scope(SubtreeScope):
    _folder_field = "folder_path"
    folder_path: str | None = setting(
        default=None,
        description="Absolute Dropbox folder path below the token's root, e.g. /Team/Docs",
        pattern=r"^(/[^/\\\x00-\x1f]+)+$",
    )

    def __post_init__(self):
        super().__post_init__()
        if self.folder_path is None:
            return
        for part in self.folder_path.split("/")[1:]:
            if part.strip() in ("", ".", "..") or part != part.strip():
                raise ConfigError("scope.folder_path", "expected an explicit Dropbox folder path")
