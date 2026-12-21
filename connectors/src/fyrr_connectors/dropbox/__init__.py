"""Discover Dropbox settings without importing the HTTP client."""

__all__ = ["Dropbox"]


def __getattr__(name):
    if name == "Dropbox":
        from .connector import Dropbox

        return Dropbox
    raise AttributeError(name)
