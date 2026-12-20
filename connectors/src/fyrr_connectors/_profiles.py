"""Operator-bound principals. Profiles can replace credentials, never the source or scope."""

from .config import ConfigModel, Secret, secret, setting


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
