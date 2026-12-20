"""Bundled YouTrack provider. Discovery loads only its configuration."""

__all__ = ["YouTrack"]


def __getattr__(name):
    if name == "YouTrack":
        from .connector import YouTrack

        return YouTrack
    raise AttributeError(name)
