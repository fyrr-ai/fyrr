"""One Dataverse environment and explicitly selected Dynamics 365 accounts."""

from uuid import UUID

from .._profiles import Principal, profiles
from ..config import ConfigError, ConfigModel, Secret, secret, setting

MAX_ACCOUNTS = 64


def valid_guid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        guid = UUID(value)
    except ValueError:
        return False
    return guid.int != 0 and str(guid) == value


class Profile(Principal):
    access_token: Secret = secret(description="Personal Microsoft Entra access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="Dataverse organization HTTPS origin without a path",
        pattern=r"^https?://[^/?#@\s]+$",
    )
    access_token: Secret = secret(description="Microsoft Entra access token for this environment")

    def __post_init__(self):
        users = {p.user_id for p in self.profiles}
        if len(users) != len(self.profiles) or not all(map(valid_guid, users)):
            raise ConfigError("settings.profiles", "use unique lowercase Dataverse user GUIDs")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != len(self.profiles) + 1:
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    account_ids: list[str] = setting(
        description="Unique lowercase Dataverse account GUIDs",
        min_items=1,
        max_items=MAX_ACCOUNTS,
    )

    def __post_init__(self):
        if len(set(self.account_ids)) != len(self.account_ids) or not all(
            map(valid_guid, self.account_ids)
        ):
            raise ConfigError("scope.account_ids", "use unique lowercase GUIDs")
