"""One Box folder or the tree below it."""

from typing import Literal

from .._files import SubtreeScope
from .._profiles import AccessToken as Profile
from .._profiles import check_app_auth, profiles
from ..config import ORIGIN, ConfigModel, Secret, secret, setting


class App(ConfigModel):
    client_id: str = setting(description="Box client ID", pattern="^[!-~]+$")
    client_secret: Secret = secret(description="Box client secret")
    subject_type: Literal["enterprise", "user"] = setting(description="Box account type")
    subject_id: str = setting(description="Box enterprise or user ID", pattern="^[1-9][0-9]*$")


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
        check_app_auth(self, endpoint_error="use the default Box endpoint with app")


class Scope(SubtreeScope):
    _folder_field = "folder_id"
    folder_id: str | None = setting(
        description="Box folder ID. Omit for the whole tree",
        default=None,
        pattern="^[1-9][0-9]*$",
    )
