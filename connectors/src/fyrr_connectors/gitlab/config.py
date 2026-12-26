"""One GitLab project or group per source."""

import re

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    token: Secret = secret(description="GitLab access token with read_api scope")
    api_endpoint: str = setting(
        description="GitLab origin without the /api/v4 path",
        default="https://gitlab.com",
        pattern=ORIGIN,
    )
    corporate_domains: list[str] = setting(
        description="Domains for confirmed primary e-mail matches on self-managed GitLab",
        default_factory=list,
        max_items=64,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?\.[a-z]{2,63}", domain)
            or ".." in domain
            for domain in self.corporate_domains
        ):
            raise ConfigError("settings.corporate_domains", "must be lowercase domain names")


class Scope(ConfigModel):
    project_id: int | None = setting(
        description="Numeric GitLab project ID", minimum=1, default=None
    )
    group_id: int | None = setting(
        description="Numeric GitLab group ID, including subgroups", minimum=1, default=None
    )

    comments: bool = setting(description="Read issue and merge request comments", default=False)
    prose: bool = setting(description="Read Markdown and text files", default=False)
    code: bool = setting(description="Read source code files", default=False)
    branch: str | None = setting(
        description="Repository branch (defaults to each project's default branch)",
        default=None,
        pattern=r"^[^\s\x00]+$",
    )

    @classmethod
    def json_schema(cls) -> dict:
        return {
            **super().json_schema(),
            "oneOf": [{"required": ["project_id"]}, {"required": ["group_id"]}],
        }

    def __post_init__(self):
        if (self.project_id is None) == (self.group_id is None):
            raise ConfigError("scope", "set exactly one of project_id or group_id")
        if self.branch is not None and not (self.prose or self.code):
            raise ConfigError("scope.branch", "enable prose or code to read a branch")
