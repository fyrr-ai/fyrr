"""Discover Nextcloud settings without loading the HTTP client."""

__all__ = ["Nextcloud"]


def __getattr__(name):
    if name == "Nextcloud":
        from .connector import Nextcloud

        return Nextcloud
    raise AttributeError(name)
