"""One Gitea repository per source."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

SLUG_PATTERN = r"^[A-Za-z0-9_.-]{1,100}$"


class Settings(ConfigModel):
    token: Secret = secret(
        description="Gitea personal access token with read:repository and read:issue scopes"
    )
    api_endpoint: str = setting(
        description="Gitea origin without the /api/v1 path",
        default="https://gitea.com",
        pattern=ORIGIN,
    )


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
        for field_name in ("owner", "repository"):
            if getattr(self, field_name) in (".", ".."):
                raise ConfigError(f"scope.{field_name}", "expected valid owner/repository name")
        if not any((self.issues, self.pull_requests, self.prose, self.code)):
            raise ConfigError("scope", "must enable at least one content kind")
        if self.branch is not None:
            if not (self.prose or self.code):
                raise ConfigError("scope.branch", "enable prose or code to read a branch")
            parts = self.branch.split("/")
            if len(self.branch.encode()) > 1024 or any(part in ("", ".", "..") for part in parts):
                raise ConfigError("scope.branch", "must be a bounded branch name")
