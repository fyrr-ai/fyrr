"""GitHub App settings and repository selection."""

import re
from dataclasses import dataclass
from fnmatch import fnmatchcase

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Settings(ConfigModel):
    app_id: int = setting(description="Expected GitHub App ID", minimum=1)
    installation_id: int = setting(description="Expected installation ID", minimum=1)
    account_id: int = setting(description="Expected installation owner ID", minimum=1)
    private_key: Secret = secret(description="RS256 App private key PEM environment reference")
    api_endpoint: str = setting(
        description="REST origin; change only for a synthetic test server or trusted proxy",
        default="https://api.github.com",
        pattern=ORIGIN,
    )


def valid_name(value: str) -> bool:
    return bool(
        len(value) <= 256
        and re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", value)
        and not {".", ".."}.intersection(value.split("/"))
    )


def valid_branch(value: str) -> bool:
    return bool(value and len(value.encode()) <= 1024 and "\0" not in value)


class LanguageOverride(ConfigModel):
    path: str = setting(description="Exact repository-relative path")
    language: str = setting(description="Language name", pattern=r"^[a-z][a-z0-9_+-]{0,63}$")


@dataclass(frozen=True)
class SelectedRepository:
    id: int
    branch: str
    issues: bool
    pull_requests: bool
    prose: bool
    code: bool
    by_pattern: bool
    default_branch: bool
    history_depth: int
    code_paths: tuple[str, ...] = ()
    code_exclude: tuple[str, ...] = ()
    language_overrides: tuple[LanguageOverride, ...] = ()


class RepositoryScope(ConfigModel):
    id: int | None = setting(description="Stable numeric repository ID", minimum=1, default=None)
    name: str | None = setting(description="Repository owner/name", default=None)
    pattern: str | None = setting(description="Glob over owner/name, * for all", default=None)
    exclude: tuple[str, ...] = setting(description="Globs to exclude from pattern", default=())
    branch: str | None = setting(
        description="Branch, defaults to the repository default", default=None
    )
    issues: bool = setting(description="Include issues and comments", default=True)
    pull_requests: bool = setting(
        description="Include PRs, submitted reviews and comments", default=True
    )
    prose: bool = setting(
        description="Include Markdown, reStructuredText and prose text", default=True
    )
    code: bool = setting(
        description="Opt in to source code text for this repository", default=False
    )
    code_paths: tuple[str, ...] = setting(
        description="With code enabled, replace the legacy suffix list with source path globs",
        default=(),
    )
    code_exclude: tuple[str, ...] = setting(
        description="Exclude matching paths from the selected tree", default=()
    )
    language_overrides: tuple[LanguageOverride, ...] = setting(
        description="Trusted language choices for selected code paths", default=()
    )
    history_depth: int = setting(
        description="Recent branch commits to index, zero disables history",
        minimum=0,
        maximum=100,
        default=0,
    )

    def __post_init__(self):
        if sum(x is not None for x in (self.id, self.name, self.pattern)) != 1:
            raise ConfigError("scope.repositories", "choose one of id, name or pattern")
        if self.name is not None and not valid_name(self.name):
            raise ConfigError("scope.repositories.name", "expected owner/name")
        if (self.code_exclude or self.language_overrides) and not self.code_paths:
            raise ConfigError("scope.repositories.code_paths", "required for code rules")
        if not all(self.code_paths) or not all(self.code_exclude):
            raise ConfigError("scope.repositories.code_paths", "expected nonempty globs")
        if self.exclude and self.pattern is None:
            raise ConfigError("scope.repositories.exclude", "requires pattern")
        if self.pattern is not None:
            for glob in (self.pattern, *self.exclude):
                if glob != "*" and not valid_name(glob.replace("*", "x").replace("?", "x")):
                    raise ConfigError("scope.repositories.pattern", "expected * or owner/name glob")
        if self.branch is not None and not valid_branch(self.branch):
            raise ConfigError("scope.repositories.branch", "must be a bounded nonempty branch")
        if not any((self.issues, self.pull_requests, self.prose, self.code, self.history_depth)):
            raise ConfigError("scope.repositories", "must enable at least one content kind")

    def matches(self, name: str) -> bool:
        name = name.lower()
        if self.name is not None:
            return self.name.lower() == name
        assert self.pattern is not None
        return fnmatchcase(name, self.pattern.lower()) and not any(
            fnmatchcase(name, glob.lower()) for glob in self.exclude
        )

    def selected_branch(
        self, default: str | None, visibility: str | None, permissions: str
    ) -> str | None:
        if permissions == "sync" and visibility != "private":
            if visibility not in ("public", "internal"):
                raise ValueError("github_repository_invalid")
            if self.pattern is None:
                raise ValueError("github_sync_private_only")
            return None
        branch = self.branch or default
        if not isinstance(branch, str) or not valid_branch(branch):
            raise ValueError("github_branch_invalid")
        return branch


class Scope(ConfigModel):
    repositories: list[RepositoryScope] = setting(
        description="Repositories, branches and per-repository content toggles",
        min_items=1,
    )

    def __post_init__(self):
        keys = {
            (r.id, (r.name or "").lower(), (r.pattern or "").lower()) for r in self.repositories
        }
        if len(keys) != len(self.repositories):
            raise ConfigError("scope.repositories", "repository selectors must be unique")
