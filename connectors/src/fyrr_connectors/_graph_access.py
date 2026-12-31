"""Verify effective Microsoft Graph access under each delegated profile."""

from typing import Self
from urllib.parse import urlsplit

from ._delegated import DelegatedSnapshot
from ._graph import App, AppToken
from ._graph import Settings as GraphSettings
from ._profiles import Principal, check_app_auth, check_profiles, profiles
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
        check_profiles(self)


class Settings(TokenSettings):
    access_token: Secret | None = secret(
        description="Microsoft Graph OAuth access token", required=False
    )
    app: App | None = setting(
        description="Microsoft Entra app for fixed readers or owner-only team sources", default=None
    )

    def __post_init__(self):
        check_app_auth(
            self,
            endpoint_error="use the default Graph endpoint with app",
            allow_profiles_with_app=False,
        )


class GraphSnapshot(DelegatedSnapshot[TokenSettings, ScopeT]):
    def __init__(self, context: SourceContext[TokenSettings, ScopeT], *, team: bool = False):
        super().__init__(context)
        settings = context.settings
        self._token = None
        if isinstance(settings, Settings) and settings.app:
            if context.permissions != "fixed" and not team:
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
