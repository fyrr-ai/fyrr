"""Optional connector metadata accepted by the exact-match search filters."""

from .local_files import _fit


def name(value: object, key: str) -> str | None:
    raw = value.get(key) if isinstance(value, dict) else None
    return _fit(raw) if isinstance(raw, str) else None


def attributes(**fields: str | None) -> tuple[str, ...]:
    # The search argument accepts 384 bytes per value, less than metadata.
    return tuple(
        f"{key}={label}" for key, value in fields.items() if value and (label := _fit(value, 384))
    )
