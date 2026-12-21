"""Discover Google Chat settings without importing the HTTP client."""

__all__ = ["GoogleChat"]


def __getattr__(name):
    if name == "GoogleChat":
        from .connector import GoogleChat

        return GoogleChat
    raise AttributeError(name)
