"""Verify effective Microsoft Graph access under each delegated profile."""

from typing import Self
from urllib.parse import urlsplit

from ._delegated import DelegatedSnapshot
from ._graph import App, AppToken
from ._graph import Settings as GraphSettings
from ._profiles import Principal, profiles
from .config import ConfigError, Secret, secret, setting
from .connector import ScopeT, SourceContext


class Profile(Principal):
    user_id: str = setting(
        description="Microsoft Entra user object ID returned by /me",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    access_token: Secret = secret(description="Delegated Graph token for this user")


class TokenSettings(GraphSettings):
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


class Settings(TokenSettings):
    access_token: Secret | None = secret(
        description="Microsoft Graph OAuth access token", required=False
    )
    app: App | None = setting(
        description="Microsoft Entra app for fixed readers or Outlook team mail", default=None
    )

    def __post_init__(self):
        super().__post_init__()
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and self.profiles:
            raise ConfigError("settings.profiles", "cannot be used with app")
        if self.app and self.api_endpoint != "https://graph.microsoft.com":
            raise ConfigError("settings.api_endpoint", "use the default Graph endpoint with app")


class GraphSnapshot(DelegatedSnapshot[TokenSettings, ScopeT]):
    def __init__(self, context: SourceContext[TokenSettings, ScopeT], *, team_mail: bool = False):
        super().__init__(context)
        settings = context.settings
        self._token = None
        if isinstance(settings, Settings) and settings.app:
            if context.permissions != "fixed" and not team_mail:
                raise ConfigError("settings.app", 'works only with permissions = "fixed"')
            self._token = AppToken(settings.app)

    def _client(self, **headers):
        from ._snapshot_http import client

        settings = self.context.settings
        return client(settings.api_endpoint, settings.headers() | headers, token=self._token)

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        with delegate._client() as api:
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
        return self._graph_reader(profile.user_id)

    def _graph_reader(self, user_id: str) -> str:
        host = urlsplit(self.context.settings.api_endpoint).netloc.lower()
        return f"usr:graph:{host}:{user_id}"
