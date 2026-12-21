"""Verify effective Microsoft Graph access under each delegated profile."""

from typing import Self
from urllib.parse import urlsplit

from ._delegated import DelegatedSnapshot
from ._graph import Settings as GraphSettings
from ._profiles import Principal, profiles
from .config import ConfigError, Secret, secret, setting
from .connector import ScopeT


class Profile(Principal):
    user_id: str = setting(
        description="Microsoft Entra user object ID returned by /me",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    access_token: Secret = secret(description="Delegated Graph token for this user")


class Settings(GraphSettings):
    profiles: list[Profile] = profiles()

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


class GraphSnapshot(DelegatedSnapshot[Settings, ScopeT]):
    def _delegate(self, profile: Principal) -> Self:
        from ._snapshot_http import client

        delegate = super()._delegate(profile)
        settings = delegate.context.settings
        with client(settings.api_endpoint, settings.headers()) as api:
            info = api.get("/v1.0/me", params={"$select": "id,accountEnabled"})
            if (
                not isinstance(info, dict)
                or "error" in info
                or info.get("id") != profile.user_id
                or info.get("accountEnabled") is not True
            ):
                raise ValueError("graph_profile_mismatch")
        return delegate

    def _reader(self, profile: Principal) -> str:
        host = urlsplit(self.context.settings.api_endpoint).netloc.lower()
        return f"usr:graph:{host}:{profile.user_id}"
