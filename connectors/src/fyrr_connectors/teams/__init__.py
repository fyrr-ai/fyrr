"""Bundled Microsoft Teams provider. Discovery loads only its configuration."""

__all__ = ["Teams"]


def __getattr__(name):
    if name == "Teams":
        from .connector import Teams

        return Teams
    raise AttributeError(name)
