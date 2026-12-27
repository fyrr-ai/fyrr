"""One ServiceNow instance and either one knowledge base or specific incidents."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

SYS_ID = re.compile(r"[0-9a-f]{32}")


class Profile(Principal):
    user_id: str = setting(description="ServiceNow user sys_id", pattern="^[0-9a-f]{32}$")
    access_token: Secret = secret(description="Reader's personal ServiceNow OAuth access token")


class App(ConfigModel):
    client_id: str = setting(description="ServiceNow OAuth client ID", pattern="^[!-~]+$")
    client_secret: Secret = secret(description="ServiceNow OAuth client secret")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="ServiceNow instance HTTPS origin without a path",
        pattern=ORIGIN,
    )
    access_token: Secret | None = secret(
        description="ServiceNow OAuth access token", required=False
    )
    app: App | None = setting(description="ServiceNow OAuth client credentials", default=None)

    def __post_init__(self):
        if (self.access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of access_token or app")
        if self.app and not re.fullmatch(
            r"https://[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.service-now\.com",
            self.api_endpoint,
        ):
            raise ConfigError(
                "settings.api_endpoint", "use a ServiceNow instance endpoint with app"
            )
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(not SYS_ID.fullmatch(p.user_id) for p in self.profiles):
            raise ConfigError(
                "settings.profiles.user_id", "expected a lowercase hexadecimal sys_id"
            )
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        content = self.app.client_secret if self.app else self.access_token
        tokens = {content, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    knowledge_base_id: str | None = setting(description="Knowledge base sys_id", default=None)
    incident_ids: list[str] | None = setting(
        description="Explicit incident sys_ids instead of a knowledge base",
        min_items=1,
        max_items=64,
        default=None,
    )

    def __post_init__(self):
        if (self.knowledge_base_id is None) == (self.incident_ids is None):
            raise ConfigError("scope", "set exactly one of knowledge_base_id or incident_ids")
        if self.knowledge_base_id is not None and not SYS_ID.fullmatch(self.knowledge_base_id):
            raise ConfigError("scope.knowledge_base_id", "expected a lowercase hexadecimal sys_id")
        if self.incident_ids is not None and (
            len(set(self.incident_ids)) != len(self.incident_ids)
            or not all(SYS_ID.fullmatch(i) for i in self.incident_ids)
        ):
            raise ConfigError("scope.incident_ids", "expected unique lowercase hexadecimal sys_ids")
