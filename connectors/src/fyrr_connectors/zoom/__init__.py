"""Discover Zoom settings without importing the HTTP client."""

__all__ = ["Zoom"]


def __getattr__(name):
    if name == "Zoom":
        from .connector import Zoom

        return Zoom
    raise AttributeError(name)
