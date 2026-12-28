"""One Azure DevOps project and one explicit resource selection."""

from .._graph import App
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

_ORIGIN = "https://dev.azure.com"
_ID = "^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$"


class Profile(Principal):
    personal_access_token: Secret = secret(description="Read-only Azure DevOps PAT")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="Trusted Azure DevOps HTTPS origin",
        default=_ORIGIN,
        pattern=ORIGIN,
    )
    personal_access_token: Secret | None = secret(
        description="Read-only Azure DevOps PAT", required=False
    )
    app: App | None = setting(description="Microsoft Entra app registration", default=None)

    def __post_init__(self):
        if (self.personal_access_token is None) == (self.app is None):
            raise ConfigError("settings", "set exactly one of personal_access_token or app")
        if self.app and self.api_endpoint != _ORIGIN:
            raise ConfigError(
                "settings.api_endpoint", "use the default Azure DevOps endpoint with app"
            )
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        content = self.app.client_secret if self.app else self.personal_access_token
        tokens = [content, *(p.personal_access_token for p in self.profiles)]
        if len(set(tokens)) != len(tokens):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    organization: str = setting(
        description="Organization slug", pattern=r"^[a-zA-Z0-9][a-zA-Z0-9-]{0,49}$"
    )
    project: str = setting(description="Exact project name", pattern=r"^[\w-][\w .-]{0,63}$")
    work_item_ids: list[int] | None = setting(
        description="Work item IDs",
        default=None,
        min_items=1,
        max_items=100,
    )
    wiki_id: str | None = setting(description="Wiki UUID", pattern=_ID, default=None)
    repository_id: str | None = setting(description="Repository UUID", pattern=_ID, default=None)
    paths: list[str] | None = setting(
        description="Exact wiki page paths or repository .txt and .md paths",
        min_items=1,
        max_items=100,
        default=None,
    )

    def __post_init__(self):
        for name in ("organization", "project", "wiki_id", "repository_id"):
            value = getattr(self, name)
            if value and value != value.strip():
                raise ConfigError(f"scope.{name}", "unexpected whitespace")
        if self.work_item_ids is not None:
            ids = self.work_item_ids
            if (
                self.wiki_id
                or self.repository_id
                or self.paths
                or len(ids) != len(set(ids))
                or not all(0 < i < 1 << 31 for i in ids)
            ):
                raise ConfigError(
                    "scope.work_item_ids", "use unique positive IDs without other selections"
                )
            return
        if bool(self.wiki_id) == bool(self.repository_id) or not self.paths:
            raise ConfigError("scope", "select one wiki or repository and its paths")
        if len(set(self.paths)) != len(self.paths) or any(
            not path.startswith("/")
            or any(part in ("", ".", "..") for part in path.split("/")[1:])
            or "\\" in path
            or any(ord(c) < 32 for c in path)
            or len(path.encode()) > 400
            or (self.repository_id and not path.lower().endswith((".txt", ".md")))
            for path in self.paths
        ):
            raise ConfigError("scope.paths", "use distinct absolute file or page paths")
