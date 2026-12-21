"""Discover OneDrive settings without importing the HTTP client."""

__all__ = ["OneDrive"]


def __getattr__(name):
    if name == "OneDrive":
        from .connector import OneDrive

        return OneDrive
    raise AttributeError(name)
