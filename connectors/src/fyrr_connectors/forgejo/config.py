"""One Forgejo repository per source."""

from ..config import ORIGIN, ConfigModel, Secret, secret, setting
from ..gitea.config import SLUG_PATTERN, check_scope, check_settings


class Settings(ConfigModel):
    token: Secret = secret(
        description="Forgejo personal access token with read:repository and read:issue scopes"
    )
    api_endpoint: str = setting(
        description="Forgejo origin without the /api/v1 path",
        default="https://codeberg.org",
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
