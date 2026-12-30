"""One repository or a selection from one Bitbucket Cloud workspace."""

import re

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's personal Bitbucket bearer token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    access_token: Secret = secret(
        description="Bitbucket bearer token with pull request read access"
    )
    api_endpoint: str = setting(
        description="Bitbucket Cloud API origin, or a trusted test origin",
        default="https://api.bitbucket.org",
        pattern=ORIGIN,
    )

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


SLUG = r"^[a-z0-9_.-]{1,100}$"
_GLOB = r"^[a-z0-9_.*?-]{1,100}$"
# Reject path traversal and the final newline that a regex ending in $ can miss.
INVALID_SEGMENT = re.compile(r"\n|^\.{1,2}$")


class Scope(ConfigModel):
    workspace: str = setting(description="Workspace ID", pattern=r"^[a-z0-9_-]{1,100}$")
    repository: str | None = setting(description="Repository slug", pattern=SLUG, default=None)
    repositories: tuple[str, ...] | None = setting(
        description="Repository slugs or globs, * for all", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Repository slugs or globs to omit", default=None
    )
    comments: bool | None = setting(
        description="Read comments in repositories mode (off by default)", default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        props = schema["properties"]
        for key in ("repositories", "exclude"):
            props[key]["items"]["pattern"] = _GLOB
        for field in (
            props["workspace"],
            props["repository"],
            props["repositories"]["items"],
            props["exclude"]["items"],
        ):
            field["not"] = {"pattern": INVALID_SEGMENT.pattern}
        return {
            **schema,
            "oneOf": [{"required": ["repository"]}, {"required": ["repositories"]}],
            "dependentRequired": {"exclude": ["repositories"], "comments": ["repositories"]},
        }

    def __post_init__(self):
        if (self.repository is None) == (self.repositories is None):
            raise ConfigError("scope", "set exactly one of repository or repositories")
        for key in ("workspace", "repository"):
            value = getattr(self, key)
            if value is not None and INVALID_SEGMENT.search(value):
                raise ConfigError(f"scope.{key}", "invalid path segment")
        if self.repository is not None and (self.exclude is not None or self.comments is not None):
            raise ConfigError("scope", "exclude and comments require repositories")
        for key in ("repositories", "exclude"):
            if any(
                INVALID_SEGMENT.search(glob) or not re.fullmatch(_GLOB, glob)
                for glob in getattr(self, key) or ()
            ):
                raise ConfigError(f"scope.{key}", "expected repository slugs or globs")
