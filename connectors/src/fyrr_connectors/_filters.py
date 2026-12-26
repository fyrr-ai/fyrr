"""Optional connector metadata accepted by the exact-match search filters."""

from dataclasses import replace

from .arrow import Metadata
from .local_files import _fit


def accounts(metadata: Metadata, author: str | None, *assignees: str | None) -> Metadata:
    """Pass stable source account IDs to the writer after computing the content revision."""
    roles = {"author": [author]} if author else {}
    if assigned := sorted({account for account in assignees if account}):
        roles["assignee"] = assigned
    if not roles:
        return metadata
    return replace(
        metadata, connector_map={**(metadata.connector_map or {}), "_fyrr_accounts": roles}
    )


def numeric_account(prefix: str, user: object) -> str | None:
    uid = user.get("id") if isinstance(user, dict) else None
    return f"{prefix}:{uid}" if type(uid) is int and uid > 0 else None


def name(value: object, key: str) -> str | None:
    raw = value.get(key) if isinstance(value, dict) else None
    return _fit(raw) if isinstance(raw, str) else None


def attributes(**fields: str | None) -> tuple[str, ...]:
    # The search argument accepts 384 bytes per value, less than metadata.
    return tuple(
        f"{key}={label}" for key, value in fields.items() if value and (label := _fit(value, 384))
    )
