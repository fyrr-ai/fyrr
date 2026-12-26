"""One Gitea repository per source."""

from typing import Any, Protocol

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

SLUG_PATTERN = r"^[A-Za-z0-9_.-]{1,100}$"


class _HasEndpoint(Protocol):
    api_endpoint: str


def check_settings(settings: _HasEndpoint) -> None:
    endpoint = settings.api_endpoint
    if endpoint != endpoint.strip():
        raise ConfigError("settings.api_endpoint", "unexpected whitespace")


def check_scope(scope: Any) -> None:
    for field_name in ("owner", "repository"):
        value = getattr(scope, field_name)
        if value != value.strip() or value in (".", ".."):
            raise ConfigError(f"scope.{field_name}", "expected valid owner/repository name")
    if not any((scope.issues, scope.pull_requests, scope.prose, scope.code)):
        raise ConfigError("scope", "must enable at least one content kind")
    if scope.branch is not None:
        if not (scope.prose or scope.code):
            raise ConfigError("scope.branch", "enable prose or code to read a branch")
        parts = scope.branch.split("/")
        if len(scope.branch.encode()) > 1024 or any(part in ("", ".", "..") for part in parts):
            raise ConfigError("scope.branch", "must be a bounded branch name")


class Settings(ConfigModel):
    token: Secret = secret(
        description="Gitea personal access token with read:repository and read:issue scopes"
    )
    api_endpoint: str = setting(
        description="Gitea origin without the /api/v1 path",
        default="https://gitea.com",
        pattern=ORIGIN,
    )

    def __post_init__(self):
        check_settings(self)


class Scope(ConfigModel):
    owner: str = setting(
        description="User or organization owning the repository", pattern=SLUG_PATTERN
    )
    repository: str = setting(description="Repository name", pattern=SLUG_PATTERN)
    issues: bool = setting(description="Include issues", default=True)
    pull_requests: bool = setting(description="Include pull requests", default=True)
    comments: bool = setting(
        description="Include issue comments and pull request reviews", default=True
    )
    prose: bool = setting(description="Include Markdown and text files", default=True)
    code: bool = setting(description="Include source code files", default=False)
    branch: str | None = setting(
        description="Repository branch (defaults to the repository default branch)",
        default=None,
        pattern=r"^[^\s\x00]+$",
    )

    def __post_init__(self):
        check_scope(self)
