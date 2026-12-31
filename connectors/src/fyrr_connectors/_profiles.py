"""Operator-bound principals. Profiles can replace credentials, never the source or scope."""

import re
from typing import Any

from .config import ConfigError, ConfigModel, Secret, secret, setting


def profiles():
    return setting(
        description="Source principals and their own read credentials for permission checks",
        default_factory=list,
        max_items=64,
    )


class Principal(ConfigModel):
    user_id: str = setting(
        description="Stable principal ID explicitly bound to these credentials",
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._@+-]{0,127}$",
    )


class Token(Principal):
    token: Secret = secret(description="Principal's token")


class AccessToken(Principal):
    access_token: Secret = secret(description="Principal's access token")


class ApiToken(Principal):
    api_token: Secret = secret(description="Principal's API token")


def check_profiles(
    settings: ConfigModel,
    *,
    message: str = "use a dedicated token for each account",
    path: str = "settings.profiles",
) -> None:
    """Require unique profile user IDs and dedicated secret env vars per account."""
    entries = getattr(settings, "profiles", ())
    if len({p.user_id for p in entries}) != len(entries):
        raise ConfigError("settings.profiles", "duplicate user ID")
    tokens = [v for v in vars(settings).values() if isinstance(v, Secret)]
    for attr in ("app", "role"):
        if isinstance(nested := getattr(settings, attr, None), ConfigModel):
            tokens.extend(v for v in vars(nested).values() if isinstance(v, Secret))
    for profile in entries:
        tokens.extend(v for v in vars(profile).values() if isinstance(v, Secret))
    if len(set(tokens)) != len(tokens):
        raise ConfigError(path, message)


def check_app_auth(
    settings: Any,
    primary: str = "access_token",
    *,
    endpoint_error: str | None = None,
    endpoint_pattern: str | None = None,
    allow_profiles_with_app: bool = True,
) -> None:
    """Require exactly one of a primary token or app login, plus valid endpoint and profiles."""
    app = settings.app
    if (getattr(settings, primary) is None) == (app is None):
        raise ConfigError("settings", f"set exactly one of {primary} or app")
    if app and not allow_profiles_with_app and settings.profiles:
        raise ConfigError("settings.profiles", "cannot be used with app")
    if app and endpoint_error:
        endpoint = settings.api_endpoint
        bad = (
            not re.fullmatch(endpoint_pattern, endpoint)
            if endpoint_pattern
            else endpoint != type(settings).api_endpoint
        )
        if bad:
            raise ConfigError("settings.api_endpoint", endpoint_error)
    check_profiles(settings)


class ProfiledSettings(ConfigModel):
    def __post_init__(self) -> None:
        check_profiles(self)
